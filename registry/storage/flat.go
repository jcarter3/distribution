package storage

import (
	"context"
	"errors"
	"io"
	"iter"
	"net/http"
	"sort"
	"sync"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/registry/storage/driver"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sync/errgroup"
)

var (
	_ distribution.Registry       = (*namespaceAdapter)(nil)
	_ distribution.BlobRedirecter = (*redirectingNamespaceAdapter)(nil)
)

// NewFlatRegistry constructs a storage-backed Registry implementing the flat
// distribution.Registry interface over the existing /docker/registry/v2 layout.
func NewFlatRegistry(ctx context.Context, d driver.StorageDriver, options ...RegistryOption) (distribution.Registry, error) {
	ns, err := NewRegistry(ctx, d, options...)
	if err != nil {
		return nil, err
	}
	return AdaptNamespace(ns), nil
}

// AdaptNamespace wraps an existing distribution.Namespace as a flat
// distribution.Registry. Referrers is unimplemented and returns
// distribution.ErrUnsupported via the embedded *distribution.Funcs.
func AdaptNamespace(ns distribution.Namespace) distribution.Registry {
	reg, _ := ns.(*registry)
	base := &namespaceAdapter{
		ns:  ns,
		reg: reg,
	}
	if reg != nil && reg.blobServer != nil && reg.blobServer.redirect {
		return &redirectingNamespaceAdapter{namespaceAdapter: base}
	}
	return base
}

type redirectingNamespaceAdapter struct {
	*namespaceAdapter
}

func (a *redirectingNamespaceAdapter) Unwrap() distribution.Registry {
	return a.namespaceAdapter
}

// RedirectBlob implements distribution.BlobRedirecter when the underlying
// *storage.registry has redirect enabled.
func (a *redirectingNamespaceAdapter) RedirectBlob(r *http.Request, _ string, desc v1.Descriptor) (string, error) {
	p, err := a.reg.blobServer.pathFn(desc.Digest)
	if err != nil {
		return "", err
	}
	return a.reg.blobServer.driver.RedirectURL(r, p)
}

type namespaceAdapter struct {
	*distribution.Funcs
	ns  distribution.Namespace
	reg *registry // non-nil when ns is *storage.registry
}

type repoName string

func (n repoName) Name() string   { return string(n) }
func (n repoName) String() string { return string(n) }

func (a *namespaceAdapter) repository(ctx context.Context, repo string) (distribution.Repository, error) {
	if a.reg != nil {
		return a.reg.Repository(ctx, repoName(repo))
	}
	named, err := reference.WithName(repo)
	if err != nil {
		return nil, distribution.ErrRepositoryNameInvalid{
			Name:   repo,
			Reason: err,
		}
	}
	return a.ns.Repository(ctx, named)
}

// ResolveBlob implements distribution.Reader.
func (a *namespaceAdapter) ResolveBlob(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	desc, err := r.Blobs(ctx).Stat(ctx, dgst)
	if err != nil {
		return v1.Descriptor{}, err
	}
	if a.reg != nil {
		if _, ok := a.reg.blobServer.driver.(seekableReaderDriver); ok {
			p, err := a.reg.blobStore.path(desc.Digest)
			if err != nil {
				return v1.Descriptor{}, err
			}
			if _, err := a.reg.blobServer.driver.Stat(ctx, p); err != nil {
				if _, notFound := err.(driver.PathNotFoundError); notFound {
					return v1.Descriptor{}, distribution.ErrBlobUnknown
				}
				return v1.Descriptor{}, err
			}
		}
	}
	return desc, nil
}

// GetBlob implements distribution.Reader.
func (a *namespaceAdapter) GetBlob(ctx context.Context, repo string, dgst digest.Digest) (distribution.BlobReader, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return nil, err
	}
	blobs := r.Blobs(ctx)
	desc, err := blobs.Stat(ctx, dgst)
	if err != nil {
		return nil, err
	}
	var rc io.ReadSeekCloser
	if a.reg != nil {
		// Open directly using the already-resolved descriptor to avoid a
		// redundant global Stat and preserve seekable/sendfile reads.
		p, err := a.reg.blobStore.path(desc.Digest)
		if err != nil {
			return nil, err
		}
		if seekable, ok := a.reg.driver.(seekableReaderDriver); ok {
			rc, err = seekable.ReadSeeker(ctx, p)
			if _, ok := err.(driver.PathNotFoundError); ok {
				return nil, distribution.ErrBlobUnknown
			}
		} else {
			rc, err = newFileReader(ctx, a.reg.driver, p, desc.Size)
		}
		if err != nil {
			return nil, err
		}
	} else {
		rc, err = blobs.Open(ctx, dgst)
		if err != nil {
			return nil, err
		}
	}
	return &seekableBlobReader{ReadSeekCloser: rc, desc: desc}, nil
}

// GetBlobRange implements distribution.Reader.
func (a *namespaceAdapter) GetBlobRange(ctx context.Context, repo string, dgst digest.Digest, offset, length int64) (distribution.BlobReader, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return nil, err
	}
	blobs := r.Blobs(ctx)
	desc, err := blobs.Stat(ctx, dgst)
	if err != nil {
		return nil, err
	}
	rc, err := blobs.Open(ctx, dgst)
	if err != nil {
		return nil, err
	}
	if offset > 0 {
		if _, err := rc.Seek(offset, io.SeekStart); err != nil {
			_ = rc.Close()
			return nil, err
		}
	}
	if length >= 0 {
		return &limitedBlobReader{
			r:      io.LimitReader(rc, length),
			closer: rc,
			desc:   desc,
		}, nil
	}
	return &seekableBlobReader{ReadSeekCloser: rc, desc: desc}, nil
}

// ResolveManifest implements distribution.Reader.
func (a *namespaceAdapter) ResolveManifest(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	ms, err := r.Manifests(ctx)
	if err != nil {
		return v1.Descriptor{}, err
	}
	m, err := ms.Get(ctx, dgst)
	if err != nil {
		return v1.Descriptor{}, err
	}
	mt, payload, err := m.Payload()
	if err != nil {
		return v1.Descriptor{}, err
	}
	return v1.Descriptor{
		MediaType: mt,
		Digest:    dgst,
		Size:      int64(len(payload)),
	}, nil
}

// GetManifest implements distribution.Reader.
func (a *namespaceAdapter) GetManifest(ctx context.Context, repo string, dgst digest.Digest) (distribution.BlobReader, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return nil, err
	}
	ms, err := r.Manifests(ctx)
	if err != nil {
		return nil, err
	}
	m, err := ms.Get(ctx, dgst)
	if err != nil {
		return nil, err
	}
	mt, payload, err := m.Payload()
	if err != nil {
		return nil, err
	}
	desc := v1.Descriptor{
		MediaType: mt,
		Digest:    dgst,
		Size:      int64(len(payload)),
	}
	return distribution.NewBytesBlobReader(desc, payload), nil
}

// ResolveTag implements distribution.Reader.
func (a *namespaceAdapter) ResolveTag(ctx context.Context, repo string, tag string) (v1.Descriptor, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	tagDesc, err := r.Tags(ctx).Get(ctx, tag)
	if err != nil {
		return v1.Descriptor{}, err
	}
	ms, err := r.Manifests(ctx)
	if err != nil {
		return v1.Descriptor{}, err
	}
	m, err := ms.Get(ctx, tagDesc.Digest)
	if err != nil {
		return v1.Descriptor{}, err
	}
	mt, payload, err := m.Payload()
	if err != nil {
		return v1.Descriptor{}, err
	}
	return v1.Descriptor{
		MediaType: mt,
		Digest:    tagDesc.Digest,
		Size:      int64(len(payload)),
	}, nil
}

// GetTag implements distribution.Reader.
func (a *namespaceAdapter) GetTag(ctx context.Context, repo string, tag string) (distribution.BlobReader, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return nil, err
	}
	tagDesc, err := r.Tags(ctx).Get(ctx, tag)
	if err != nil {
		return nil, err
	}
	ms, err := r.Manifests(ctx)
	if err != nil {
		return nil, err
	}
	m, err := ms.Get(ctx, tagDesc.Digest)
	if err != nil {
		return nil, err
	}
	mt, payload, err := m.Payload()
	if err != nil {
		return nil, err
	}
	desc := v1.Descriptor{
		MediaType: mt,
		Digest:    tagDesc.Digest,
		Size:      int64(len(payload)),
	}
	return distribution.NewBytesBlobReader(desc, payload), nil
}

// PushBlob implements distribution.Writer.
func (a *namespaceAdapter) PushBlob(ctx context.Context, repo string, desc v1.Descriptor, src io.Reader) (v1.Descriptor, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	bw, err := r.Blobs(ctx).Create(ctx)
	if err != nil {
		return v1.Descriptor{}, err
	}
	if _, err := io.Copy(bw, src); err != nil {
		_ = bw.Cancel(ctx)
		return v1.Descriptor{}, err
	}
	canonical, err := bw.Commit(ctx, desc)
	if err != nil {
		_ = bw.Cancel(ctx)
		return v1.Descriptor{}, err
	}
	return canonical, nil
}

// PushBlobChunked implements distribution.Writer.
func (a *namespaceAdapter) PushBlobChunked(ctx context.Context, repo string, _ int) (distribution.BlobWriter, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return nil, err
	}
	return r.Blobs(ctx).Create(ctx)
}

// PushBlobChunkedResume implements distribution.Writer.
func (a *namespaceAdapter) PushBlobChunkedResume(ctx context.Context, repo, id string, _ int64, _ int) (distribution.BlobWriter, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return nil, err
	}
	return r.Blobs(ctx).Resume(ctx, id)
}

// MountBlob implements distribution.Writer.
func (a *namespaceAdapter) MountBlob(ctx context.Context, fromRepo, toRepo string, dgst digest.Digest) (v1.Descriptor, error) {
	fromNamed, err := reference.WithName(fromRepo)
	if err != nil {
		return v1.Descriptor{}, distribution.ErrRepositoryNameInvalid{Name: fromRepo, Reason: err}
	}
	canonical, err := reference.WithDigest(fromNamed, dgst)
	if err != nil {
		return v1.Descriptor{}, err
	}
	r, err := a.repository(ctx, toRepo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	bw, err := r.Blobs(ctx).Create(ctx, WithMountFrom(canonical))
	if err != nil {
		var ebm distribution.ErrBlobMounted
		if errors.As(err, &ebm) {
			return ebm.Descriptor, nil
		}
		return v1.Descriptor{}, err
	}
	_ = bw.Cancel(ctx)
	return v1.Descriptor{}, distribution.ErrUnsupported
}

// PushManifest implements distribution.Writer.
func (a *namespaceAdapter) PushManifest(ctx context.Context, repo string, mediaType string, payload []byte, params *distribution.PushManifestParams) (v1.Descriptor, error) {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	manifest, desc, err := distribution.UnmarshalManifest(mediaType, payload)
	if err != nil {
		return v1.Descriptor{}, err
	}
	if params != nil && params.Digest != "" && desc.Digest != params.Digest {
		return v1.Descriptor{}, distribution.ErrManifestUnverified{}
	}

	var putOpts []distribution.ManifestServiceOption
	var serviceOpts []distribution.ManifestServiceOption
	if params != nil {
		for _, tag := range params.Tags {
			putOpts = append(putOpts, distribution.WithTag(tag))
		}
		if params.SkipLayerVerification {
			serviceOpts = append(serviceOpts, SkipLayerVerification())
		}
	}

	ms, err := r.Manifests(ctx, serviceOpts...)
	if err != nil {
		return v1.Descriptor{}, err
	}
	dgst, err := ms.Put(ctx, manifest, putOpts...)
	if err != nil {
		return v1.Descriptor{}, err
	}

	mt, _, err := manifest.Payload()
	if err != nil {
		return v1.Descriptor{}, err
	}
	canonical := v1.Descriptor{
		MediaType: mt,
		Digest:    dgst,
		Size:      int64(len(payload)),
	}

	if params != nil && len(params.Tags) > 0 {
		ts := r.Tags(ctx)
		for _, tag := range params.Tags {
			if err := ts.Tag(ctx, tag, canonical); err != nil {
				return v1.Descriptor{}, err
			}
		}
	}

	return canonical, nil
}

// DeleteBlob implements distribution.Deleter.
func (a *namespaceAdapter) DeleteBlob(ctx context.Context, repo string, dgst digest.Digest) error {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return err
	}
	return r.Blobs(ctx).Delete(ctx, dgst)
}

// DeleteManifest implements distribution.Deleter, deleting the manifest and
// untagging any tags referencing it.
func (a *namespaceAdapter) DeleteManifest(ctx context.Context, repo string, dgst digest.Digest) error {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return err
	}
	ms, err := r.Manifests(ctx)
	if err != nil {
		return err
	}
	if err := ms.Delete(ctx, dgst); err != nil {
		return err
	}

	tagService := r.Tags(ctx)
	referencedTags, err := tagService.Lookup(ctx, v1.Descriptor{Digest: dgst})
	if err != nil {
		return err
	}

	var (
		errs []error
		mu   sync.Mutex
	)
	var g errgroup.Group
	g.SetLimit(DefaultConcurrencyLimit)
	for _, tag := range referencedTags {
		g.Go(func() error {
			if err := tagService.Untag(ctx, tag); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
			return nil
		})
	}
	_ = g.Wait()
	return errors.Join(errs...)
}

// DeleteTag implements distribution.Deleter.
func (a *namespaceAdapter) DeleteTag(ctx context.Context, repo string, tag string) error {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return err
	}
	return r.Tags(ctx).Untag(ctx, tag)
}

// Tags implements distribution.Lister.
func (a *namespaceAdapter) Tags(ctx context.Context, repo string, params *distribution.ListParams) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		r, err := a.repository(ctx, repo)
		if err != nil {
			yield("", err)
			return
		}

		var startAfter string
		listLimit := -1
		if params != nil {
			startAfter = params.StartAfter
			if params.Limit > 0 {
				listLimit = params.Limit
			}
		}

		tags, err := r.Tags(ctx).List(ctx, listLimit, startAfter)
		if err != nil && !errors.Is(err, io.EOF) {
			yield("", err)
			return
		}

		if listLimit < 0 && startAfter == "" {
			sort.Strings(tags)
		}
		for _, tag := range tags {
			if !yield(tag, nil) {
				return
			}
		}
	}
}

// Repositories implements distribution.Lister.
func (a *namespaceAdapter) Repositories(ctx context.Context, params *distribution.ListParams) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		var last string
		var limit int
		if params != nil {
			last = params.StartAfter
			limit = params.Limit
		}

		const chunkSize = 256
		buf := make([]string, chunkSize)
		count := 0

		for {
			n, err := a.ns.Repositories(ctx, buf, last)
			for i := 0; i < n; i++ {
				if limit > 0 && count >= limit {
					return
				}
				if !yield(buf[i], nil) {
					return
				}
				count++
				last = buf[i]
			}
			if errors.Is(err, io.EOF) || n == 0 {
				return
			}
			if err != nil {
				yield("", err)
				return
			}
		}
	}
}

type seekableBlobReader struct {
	io.ReadSeekCloser
	desc v1.Descriptor
}

func (r *seekableBlobReader) Descriptor() v1.Descriptor { return r.desc }
func (r *seekableBlobReader) Unwrap() io.ReadSeekCloser { return r.ReadSeekCloser }

type limitedBlobReader struct {
	r      io.Reader
	closer io.Closer
	desc   v1.Descriptor
}

func (r *limitedBlobReader) Read(p []byte) (int, error) { return r.r.Read(p) }
func (r *limitedBlobReader) Close() error               { return r.closer.Close() }
func (r *limitedBlobReader) Descriptor() v1.Descriptor  { return r.desc }
