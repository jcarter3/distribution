package distribution

import (
	"bytes"
	"context"
	"io"
	"iter"
	"net/http"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

// Registry is the flat, composable domain interface for an OCI registry.
// HTTP concerns (ServeBlob, redirects, notifications) live at the HTTP layer,
// not inside this interface.
//
// Implementations must embed *Funcs (satisfying private()) so new core methods
// can be added in the future without breaking external implementations, and
// partial implementations or test stubs get ErrUnsupported defaults for free.
type Registry interface {
	Reader
	Writer
	Deleter
	Lister
	private()
}

// ReadWriter combines the Reader and Writer interfaces.
type ReadWriter interface {
	Reader
	Writer
}

// Reader defines registry operations that read or resolve blobs, manifests,
// and tags.
type Reader interface {
	// ResolveBlob returns the descriptor (MediaType, Digest, Size) for a blob
	// without streaming its content.
	ResolveBlob(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error)

	// ResolveManifest returns the descriptor (MediaType, Digest, Size) for a
	// manifest by digest without streaming its content.
	ResolveManifest(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error)

	// ResolveTag returns the descriptor (MediaType, Digest, Size) for the
	// manifest referenced by tag without streaming its content.
	ResolveTag(ctx context.Context, repo string, tag string) (v1.Descriptor, error)

	// GetBlob returns a streaming reader for the blob with the given digest.
	GetBlob(ctx context.Context, repo string, dgst digest.Digest) (BlobReader, error)

	// GetBlobRange returns a streaming reader for a byte range of the blob
	// starting at offset for up to length bytes. If length is negative, the
	// reader streams from offset to EOF.
	GetBlobRange(ctx context.Context, repo string, dgst digest.Digest, offset, length int64) (BlobReader, error)

	// GetManifest returns a streaming reader for the manifest with the given digest.
	GetManifest(ctx context.Context, repo string, dgst digest.Digest) (BlobReader, error)

	// GetTag returns a streaming reader for the manifest referenced by tag.
	GetTag(ctx context.Context, repo string, tag string) (BlobReader, error)
}

// Writer defines registry operations that write blobs, manifests, and tags.
type Writer interface {
	// PushBlob stores a blob described by desc in repo, reading content from r.
	// It returns the canonical descriptor for the stored blob.
	PushBlob(ctx context.Context, repo string, desc v1.Descriptor, r io.Reader) (v1.Descriptor, error)

	// PushBlobChunked starts a chunked blob upload session in repo.
	// chunkSize is a hint for the chunk size; 0 selects a backend default.
	PushBlobChunked(ctx context.Context, repo string, chunkSize int) (BlobWriter, error)

	// PushBlobChunkedResume resumes a previously started chunked blob upload
	// identified by id at the given offset. A negative offset resumes from the
	// last written byte.
	PushBlobChunkedResume(ctx context.Context, repo, id string, offset int64, chunkSize int) (BlobWriter, error)

	// MountBlob makes a blob with digest dgst in fromRepo available in toRepo
	// without re-uploading its content, returning its canonical descriptor.
	MountBlob(ctx context.Context, fromRepo, toRepo string, dgst digest.Digest) (v1.Descriptor, error)

	// PushManifest validates and stores raw manifest bytes with the given media
	// type. Optional digest verification, tags, and preconditions are passed in
	// params.
	PushManifest(ctx context.Context, repo string, mediaType string, payload []byte, params *PushManifestParams) (v1.Descriptor, error)
}

// Deleter defines registry operations that delete blobs, manifests, and tags.
type Deleter interface {
	DeleteBlob(ctx context.Context, repo string, dgst digest.Digest) error
	DeleteManifest(ctx context.Context, repo string, dgst digest.Digest) error
	DeleteTag(ctx context.Context, repo string, tag string) error
}

// Lister defines registry operations that enumerate tags, referrers, and
// repositories.
type Lister interface {
	// Tags yields tags in repo in lexical order.
	Tags(ctx context.Context, repo string, params *ListParams) iter.Seq2[string, error]

	// Referrers yields descriptors of manifests in repo whose subject is the
	// given digest, optionally filtered by artifact type. Backends that do not
	// yet index referrers yield ErrUnsupported.
	Referrers(ctx context.Context, repo string, subject digest.Digest, params *ReferrersParams) iter.Seq2[v1.Descriptor, error]

	// Repositories yields repository names in lexical order.
	Repositories(ctx context.Context, params *ListParams) iter.Seq2[string, error]
}

// PushManifestParams holds optional parameters for Writer.PushManifest.
type PushManifestParams struct {
	Digest                digest.Digest // optional expected digest
	Tags                  []string      // optional tag(s) to assign atomically
	IfMatch               string        // optional ETag/digest precondition for conditional tag updates
	SkipLayerVerification bool          // skip verifying referenced layers exist (used by pull-through caches)
}

// ListParams holds optional pagination parameters for Lister.Tags and
// Lister.Repositories.
type ListParams struct {
	StartAfter string
	Limit      int
}

// ReferrersParams holds optional filter parameters for Lister.Referrers.
type ReferrersParams struct {
	ArtifactType string
}

// BlobReader provides streaming access to a blob or manifest along with its
// resolved descriptor. Implementations backed by seekable storage may also
// implement io.ReadSeeker.
type BlobReader interface {
	io.ReadCloser
	Descriptor() v1.Descriptor
}

// NewBytesBlobReader returns a seekable BlobReader backed by an in-memory byte
// slice.
func NewBytesBlobReader(desc v1.Descriptor, data []byte) BlobReader {
	return &bytesBlobReader{
		Reader: bytes.NewReader(data),
		desc:   desc,
	}
}

type bytesBlobReader struct {
	*bytes.Reader
	desc v1.Descriptor
}

func (r *bytesBlobReader) Close() error              { return nil }
func (r *bytesBlobReader) Descriptor() v1.Descriptor { return r.desc }

// ErrorSeq returns an iter.Seq2 that immediately yields a single zero value and
// err.
func ErrorSeq[T any](err error) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		yield(zero, err)
	}
}

// BlobRedirecter is an optional capability interface for backends that can
// serve blobs via presigned or CDN redirect URLs.
type BlobRedirecter interface {
	RedirectBlob(r *http.Request, repo string, desc v1.Descriptor) (redirectURL string, err error)
}

// TagHistoryParams holds optional pagination parameters for
// TagHistoryProvider.TagHistory.
type TagHistoryParams struct {
	StartAfter string
	Limit      int
}

// TagHistoryProvider is an optional capability interface for backends that
// track historical descriptors assigned to a tag.
type TagHistoryProvider interface {
	TagHistory(ctx context.Context, repo, tag string, params *TagHistoryParams) iter.Seq2[v1.Descriptor, error]
}

// GCOpts configures a backend-native garbage collection run.
type GCOpts struct {
	DryRun         bool
	RemoveUntagged bool
}

// GarbageCollector is an optional capability interface for backends that
// support backend-native garbage collection.
type GarbageCollector interface {
	GarbageCollect(ctx context.Context, opts GCOpts) error
}

// Unwrapper is implemented by Registry middleware wrappers so callers can
// discover optional capability interfaces on underlying backends via As.
type Unwrapper interface {
	Unwrap() Registry
}

// As inspects r and any wrapped Registries (via Unwrapper) for the first value
// implementing capability interface T, analogous to errors.As.
func As[T any](r Registry) (T, bool) {
	for r != nil {
		if target, ok := any(r).(T); ok {
			return target, true
		}
		u, ok := r.(Unwrapper)
		if !ok {
			break
		}
		r = u.Unwrap()
	}
	var zero T
	return zero, false
}
