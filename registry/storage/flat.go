package storage

import (
	"context"
	"errors"
	"io"
	"iter"
	"net/http"
	"sort"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/registry/storage/driver"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

var (
	_ distribution.Registry       = (*namespaceAdapter)(nil)
	_ distribution.BlobRedirecter = (*namespaceAdapter)(nil)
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
	return &namespaceAdapter{
		ns:  ns,
		reg: reg,
	}
}

type namespaceAdapter struct {
	*distribution.Funcs
	ns  distribution.Namespace
	reg *registry // non-nil when ns is *storage.registry
}

func (a *namespaceAdapter) repository(ctx context.Context, repo string) (distribution.Repository, error) {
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
	return r.Blobs(ctx).Stat(ctx, dgst)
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
	rc, err := blobs.Open(ctx, dgst)
	if err != nil {
		return nil, err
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
	return a.ResolveManifest(ctx, repo, tagDesc.Digest)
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
	return a.GetManifest(ctx, repo, tagDesc.Digest)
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

	var opts []distribution.ManifestServiceOption
	if params != nil {
		for _, tag := range params.Tags {
			opts = append(opts, distribution.WithTag(tag))
		}
	}

	ms, err := r.Manifests(ctx)
	if err != nil {
		return v1.Descriptor{}, err
	}
	dgst, err := ms.Put(ctx, manifest, opts...)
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

// DeleteManifest implements distribution.Deleter.
func (a *namespaceAdapter) DeleteManifest(ctx context.Context, repo string, dgst digest.Digest) error {
	r, err := a.repository(ctx, repo)
	if err != nil {
		return err
	}
	ms, err := r.Manifests(ctx)
	if err != nil {
		return err
	}
	return ms.Delete(ctx, dgst)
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
		tags, err := r.Tags(ctx).All(ctx)
		if err != nil {
			yield("", err)
			return
		}
		sort.Strings(tags)

		var startAfter string
		var limit int
		if params != nil {
			startAfter = params.StartAfter
			limit = params.Limit
		}

		start := 0
		if startAfter != "" {
			start = sort.SearchStrings(tags, startAfter)
			if start < len(tags) && tags[start] == startAfter {
				start++
			}
		}

		count := 0
		for _, tag := range tags[start:] {
			if limit > 0 && count >= limit {
				return
			}
			if !yield(tag, nil) {
				return
			}
			count++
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

// RedirectBlob implements distribution.BlobRedirecter when the underlying
// Namespace is a *storage.registry with redirect enabled.
func (a *namespaceAdapter) RedirectBlob(r *http.Request, _ string, desc v1.Descriptor) (string, error) {
	if a.reg == nil || a.reg.blobServer == nil || !a.reg.blobServer.redirect {
		return "", nil
	}
	p, err := a.reg.blobServer.pathFn(desc.Digest)
	if err != nil {
		return "", err
	}
	return a.reg.blobServer.driver.RedirectURL(r, p)
}

type seekableBlobReader struct {
	io.ReadSeekCloser
	desc v1.Descriptor
}

func (r *seekableBlobReader) Descriptor() v1.Descriptor { return r.desc }

type limitedBlobReader struct {
	r      io.Reader
	closer io.Closer
	desc   v1.Descriptor
}

func (r *limitedBlobReader) Read(p []byte) (int, error) { return r.r.Read(p) }
func (r *limitedBlobReader) Close() error               { return r.closer.Close() }
func (r *limitedBlobReader) Descriptor() v1.Descriptor  { return r.desc }
