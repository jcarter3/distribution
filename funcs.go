package distribution

import (
	"context"
	"fmt"
	"io"
	"iter"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

var _ Registry = (*Funcs)(nil)

// Funcs implements Registry by delegating each method to its corresponding
// function field. When a field is nil (or when Funcs itself is nil), the method
// returns ErrUnsupported (or a single-error iterator for Lister methods).
//
// Registry implementations must embed *Funcs to satisfy Registry's unexported
// private() method, ensuring future additions to Registry remain backwards
// compatible.
type Funcs struct {
	NewError func(ctx context.Context, methodName, repo string) error

	ResolveBlob_           func(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error)
	ResolveManifest_       func(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error)
	ResolveTag_            func(ctx context.Context, repo string, tag string) (v1.Descriptor, error)
	GetBlob_               func(ctx context.Context, repo string, dgst digest.Digest) (BlobReader, error)
	GetBlobRange_          func(ctx context.Context, repo string, dgst digest.Digest, offset, length int64) (BlobReader, error)
	GetManifest_           func(ctx context.Context, repo string, dgst digest.Digest) (BlobReader, error)
	GetTag_                func(ctx context.Context, repo string, tag string) (BlobReader, error)
	PushBlob_              func(ctx context.Context, repo string, desc v1.Descriptor, r io.Reader) (v1.Descriptor, error)
	PushBlobChunked_       func(ctx context.Context, repo string, chunkSize int) (BlobWriter, error)
	PushBlobChunkedResume_ func(ctx context.Context, repo, id string, offset int64, chunkSize int) (BlobWriter, error)
	MountBlob_             func(ctx context.Context, fromRepo, toRepo string, dgst digest.Digest) (v1.Descriptor, error)
	PushManifest_          func(ctx context.Context, repo string, mediaType string, payload []byte, params *PushManifestParams) (v1.Descriptor, error)
	DeleteBlob_            func(ctx context.Context, repo string, dgst digest.Digest) error
	DeleteManifest_        func(ctx context.Context, repo string, dgst digest.Digest) error
	DeleteTag_             func(ctx context.Context, repo string, tag string) error
	Tags_                  func(ctx context.Context, repo string, params *ListParams) iter.Seq2[string, error]
	Referrers_             func(ctx context.Context, repo string, subject digest.Digest, params *ReferrersParams) iter.Seq2[v1.Descriptor, error]
	Repositories_          func(ctx context.Context, params *ListParams) iter.Seq2[string, error]
}

func (*Funcs) private() {}

func (f *Funcs) newError(ctx context.Context, methodName, repo string) error {
	if f != nil && f.NewError != nil {
		return f.NewError(ctx, methodName, repo)
	}
	return fmt.Errorf("%s: %w", methodName, ErrUnsupported)
}

func (f *Funcs) ResolveBlob(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	if f != nil && f.ResolveBlob_ != nil {
		return f.ResolveBlob_(ctx, repo, dgst)
	}
	return v1.Descriptor{}, f.newError(ctx, "ResolveBlob", repo)
}

func (f *Funcs) ResolveManifest(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	if f != nil && f.ResolveManifest_ != nil {
		return f.ResolveManifest_(ctx, repo, dgst)
	}
	return v1.Descriptor{}, f.newError(ctx, "ResolveManifest", repo)
}

func (f *Funcs) ResolveTag(ctx context.Context, repo string, tag string) (v1.Descriptor, error) {
	if f != nil && f.ResolveTag_ != nil {
		return f.ResolveTag_(ctx, repo, tag)
	}
	return v1.Descriptor{}, f.newError(ctx, "ResolveTag", repo)
}

func (f *Funcs) GetBlob(ctx context.Context, repo string, dgst digest.Digest) (BlobReader, error) {
	if f != nil && f.GetBlob_ != nil {
		return f.GetBlob_(ctx, repo, dgst)
	}
	return nil, f.newError(ctx, "GetBlob", repo)
}

func (f *Funcs) GetBlobRange(ctx context.Context, repo string, dgst digest.Digest, offset, length int64) (BlobReader, error) {
	if f != nil && f.GetBlobRange_ != nil {
		return f.GetBlobRange_(ctx, repo, dgst, offset, length)
	}
	return nil, f.newError(ctx, "GetBlobRange", repo)
}

func (f *Funcs) GetManifest(ctx context.Context, repo string, dgst digest.Digest) (BlobReader, error) {
	if f != nil && f.GetManifest_ != nil {
		return f.GetManifest_(ctx, repo, dgst)
	}
	return nil, f.newError(ctx, "GetManifest", repo)
}

func (f *Funcs) GetTag(ctx context.Context, repo string, tag string) (BlobReader, error) {
	if f != nil && f.GetTag_ != nil {
		return f.GetTag_(ctx, repo, tag)
	}
	return nil, f.newError(ctx, "GetTag", repo)
}

func (f *Funcs) PushBlob(ctx context.Context, repo string, desc v1.Descriptor, r io.Reader) (v1.Descriptor, error) {
	if f != nil && f.PushBlob_ != nil {
		return f.PushBlob_(ctx, repo, desc, r)
	}
	return v1.Descriptor{}, f.newError(ctx, "PushBlob", repo)
}

func (f *Funcs) PushBlobChunked(ctx context.Context, repo string, chunkSize int) (BlobWriter, error) {
	if f != nil && f.PushBlobChunked_ != nil {
		return f.PushBlobChunked_(ctx, repo, chunkSize)
	}
	return nil, f.newError(ctx, "PushBlobChunked", repo)
}

func (f *Funcs) PushBlobChunkedResume(ctx context.Context, repo, id string, offset int64, chunkSize int) (BlobWriter, error) {
	if f != nil && f.PushBlobChunkedResume_ != nil {
		return f.PushBlobChunkedResume_(ctx, repo, id, offset, chunkSize)
	}
	return nil, f.newError(ctx, "PushBlobChunkedResume", repo)
}

func (f *Funcs) MountBlob(ctx context.Context, fromRepo, toRepo string, dgst digest.Digest) (v1.Descriptor, error) {
	if f != nil && f.MountBlob_ != nil {
		return f.MountBlob_(ctx, fromRepo, toRepo, dgst)
	}
	return v1.Descriptor{}, f.newError(ctx, "MountBlob", toRepo)
}

func (f *Funcs) PushManifest(ctx context.Context, repo string, mediaType string, payload []byte, params *PushManifestParams) (v1.Descriptor, error) {
	if f != nil && f.PushManifest_ != nil {
		return f.PushManifest_(ctx, repo, mediaType, payload, params)
	}
	return v1.Descriptor{}, f.newError(ctx, "PushManifest", repo)
}

func (f *Funcs) DeleteBlob(ctx context.Context, repo string, dgst digest.Digest) error {
	if f != nil && f.DeleteBlob_ != nil {
		return f.DeleteBlob_(ctx, repo, dgst)
	}
	return f.newError(ctx, "DeleteBlob", repo)
}

func (f *Funcs) DeleteManifest(ctx context.Context, repo string, dgst digest.Digest) error {
	if f != nil && f.DeleteManifest_ != nil {
		return f.DeleteManifest_(ctx, repo, dgst)
	}
	return f.newError(ctx, "DeleteManifest", repo)
}

func (f *Funcs) DeleteTag(ctx context.Context, repo string, tag string) error {
	if f != nil && f.DeleteTag_ != nil {
		return f.DeleteTag_(ctx, repo, tag)
	}
	return f.newError(ctx, "DeleteTag", repo)
}

func (f *Funcs) Tags(ctx context.Context, repo string, params *ListParams) iter.Seq2[string, error] {
	if f != nil && f.Tags_ != nil {
		return f.Tags_(ctx, repo, params)
	}
	return ErrorSeq[string](f.newError(ctx, "Tags", repo))
}

func (f *Funcs) Referrers(ctx context.Context, repo string, subject digest.Digest, params *ReferrersParams) iter.Seq2[v1.Descriptor, error] {
	if f != nil && f.Referrers_ != nil {
		return f.Referrers_(ctx, repo, subject, params)
	}
	return ErrorSeq[v1.Descriptor](f.newError(ctx, "Referrers", repo))
}

func (f *Funcs) Repositories(ctx context.Context, params *ListParams) iter.Seq2[string, error] {
	if f != nil && f.Repositories_ != nil {
		return f.Repositories_(ctx, params)
	}
	return ErrorSeq[string](f.newError(ctx, "Repositories", ""))
}
