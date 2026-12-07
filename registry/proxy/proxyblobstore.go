package proxy

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/internal/dcontext"
	"github.com/distribution/distribution/v3/registry/proxy/scheduler"
	"github.com/distribution/reference"
)

// inflight tracks currently downloading blobs.
var inflight = make(map[digest.Digest]struct{})

// mu protects inflight.
var mu sync.Mutex

// ResolveBlob checks local storage first, falling back to the remote registry
// on a cache miss.
func (pr *proxyingRegistry) ResolveBlob(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	desc, err := pr.local.ResolveBlob(ctx, repo, dgst)
	if err == nil {
		return desc, nil
	}
	if !errors.Is(err, distribution.ErrBlobUnknown) {
		return v1.Descriptor{}, err
	}

	if err := pr.authChallenger.tryEstablishChallenges(ctx); err != nil {
		return v1.Descriptor{}, err
	}

	remoteRepo, _, err := pr.remoteRepository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	return remoteRepo.Blobs(ctx).Stat(ctx, dgst)
}

// GetBlob serves a blob from local storage when cached, or streams it from the
// remote registry while concurrently populating the local cache.
func (pr *proxyingRegistry) GetBlob(ctx context.Context, repo string, dgst digest.Digest) (distribution.BlobReader, error) {
	if br, err := pr.local.GetBlob(ctx, repo, dgst); err == nil {
		proxyMetrics.BlobPush(uint64(br.Descriptor().Size), true)
		return br, nil
	}

	if err := pr.authChallenger.tryEstablishChallenges(ctx); err != nil {
		return nil, err
	}

	remoteRepo, named, err := pr.remoteRepository(ctx, repo)
	if err != nil {
		return nil, err
	}
	remoteBlobs := remoteRepo.Blobs(ctx)

	desc, err := remoteBlobs.Stat(ctx, dgst)
	if err != nil {
		return nil, err
	}
	if desc.Digest == "" {
		desc.Digest = dgst
	}

	remoteReader, err := remoteBlobs.Open(ctx, dgst)
	if err != nil {
		return nil, err
	}

	mu.Lock()
	_, alreadyInflight := inflight[dgst]
	if !alreadyInflight {
		inflight[dgst] = struct{}{}
	}
	mu.Unlock()

	if alreadyInflight {
		// Another request is already populating the local cache for this digest;
		// stream directly from upstream without a duplicate cache write.
		return &proxyStreamBlobReader{
			rc:        remoteReader,
			desc:      desc,
			remaining: desc.Size,
		}, nil
	}

	releaseInflight := func() {
		mu.Lock()
		delete(inflight, dgst)
		mu.Unlock()
	}

	// Create a detached context for the cache writer so commit/cancel can
	// finish even if the HTTP request context is canceled.
	writerCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pr.cacheWriteTimeout)
	bw, err := pr.local.PushBlobChunked(writerCtx, repo, 0)
	if err != nil {
		cancel()
		releaseInflight()
		_ = remoteReader.Close()
		return nil, err
	}

	// Empty blobs have no body reads; commit immediately before returning.
	if desc.Size == 0 {
		_ = remoteReader.Close()
		_, err = bw.Commit(writerCtx, desc)
		if err != nil {
			if cancelErr := bw.Cancel(writerCtx); cancelErr != nil {
				slog.ErrorContext(ctx, "error canceling blob writer", "error", cancelErr)
			}
			cancel()
			releaseInflight()
			return nil, err
		}
		pr.scheduleBlobExpiration(ctx, named, dgst)
		proxyMetrics.BlobPull(0)
		proxyMetrics.BlobPush(0, false)
		cancel()
		releaseInflight()
		return distribution.NewBytesBlobReader(desc, nil), nil
	}

	return &proxyCachingBlobReader{
		ctx:             ctx,
		writerCtx:       writerCtx,
		cancelWriterCtx: cancel,
		rc:              remoteReader,
		bw:              bw,
		desc:            desc,
		remaining:       desc.Size,
		repoName:        named,
		dgst:            dgst,
		scheduler:       pr.scheduler,
		ttl:             pr.ttl,
		releaseInflight: releaseInflight,
	}, nil
}

// ServeBlobRange forwards HTTP Range requests directly to upstream on a cache
// miss when rangePassthrough is enabled, without populating the local cache.
// Returns served=false when the request should be handled by the normal GetBlob path.
func (pr *proxyingRegistry) ServeBlobRange(ctx context.Context, w http.ResponseWriter, r *http.Request, repo string, dgst digest.Digest) (v1.Descriptor, bool, error) {
	if !pr.rangePassthrough || r.Method != http.MethodGet || r.Header.Get("Range") == "" {
		return v1.Descriptor{}, false, nil
	}

	// If cached locally, let normal GetBlob + http.ServeContent serve the range.
	if _, err := pr.local.ResolveBlob(ctx, repo, dgst); err == nil {
		return v1.Descriptor{}, false, nil
	}

	if err := pr.authChallenger.tryEstablishChallenges(ctx); err != nil {
		return v1.Descriptor{}, true, err
	}

	remoteRepo, _, err := pr.remoteRepository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, true, err
	}

	// Range responses, including a full 200 fallback, never enter the cache
	// writer or the digest-wide inflight path.
	ctx, w = dcontext.WithResponseWriter(ctx, w)
	err = remoteRepo.Blobs(ctx).ServeBlob(ctx, w, r, dgst)
	status, _ := ctx.Value("http.response.status").(int)
	var desc v1.Descriptor
	if err == nil && (status == http.StatusOK || status == http.StatusPartialContent) {
		written, _ := ctx.Value("http.response.written").(int64)
		proxyMetrics.BlobPull(uint64(written))
		proxyMetrics.BlobPush(uint64(written), false)

		desc = v1.Descriptor{
			Digest:    dgst,
			MediaType: w.Header().Get("Content-Type"),
			Size:      blobSizeFromHeaders(w.Header(), written),
		}
	}
	return desc, true, err
}

func blobSizeFromHeaders(h http.Header, fallback int64) int64 {
	if cr := h.Get("Content-Range"); cr != "" {
		if _, total, ok := strings.Cut(cr, "/"); ok && total != "*" {
			if n, err := strconv.ParseInt(total, 10, 64); err == nil {
				return n
			}
		}
	}
	if cl := h.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil {
			return n
		}
	}
	return fallback
}

func (pr *proxyingRegistry) scheduleBlobExpiration(ctx context.Context, repoName reference.Named, dgst digest.Digest) {
	if pr.scheduler == nil || pr.ttl == nil {
		return
	}
	blobRef, err := reference.WithDigest(repoName, dgst)
	if err != nil {
		slog.ErrorContext(ctx, "error creating reference", "error", err)
		return
	}
	if err := pr.scheduler.AddBlob(blobRef, *pr.ttl); err != nil {
		slog.ErrorContext(ctx, "error adding blob", "error", err)
	}
}

// proxyStreamBlobReader streams a blob directly from upstream without caching
// locally (used when another request is already caching the same digest).
type proxyStreamBlobReader struct {
	rc        io.ReadCloser
	desc      v1.Descriptor
	remaining int64
	recorded  bool
}

func (r *proxyStreamBlobReader) Descriptor() v1.Descriptor { return r.desc }

func (r *proxyStreamBlobReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		r.recordMetrics()
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.rc.Read(p)
	r.remaining -= int64(n)
	if r.remaining == 0 || errors.Is(err, io.EOF) {
		if r.remaining == 0 {
			r.recordMetrics()
			return n, io.EOF
		}
	}
	return n, err
}

func (r *proxyStreamBlobReader) recordMetrics() {
	if !r.recorded {
		r.recorded = true
		proxyMetrics.BlobPull(uint64(r.desc.Size))
		proxyMetrics.BlobPush(uint64(r.desc.Size), false)
	}
}

func (r *proxyStreamBlobReader) Close() error {
	return r.rc.Close()
}

// proxyCachingBlobReader streams a blob from upstream while writing each chunk
// into a local BlobWriter, committing on completion or canceling on early close.
type proxyCachingBlobReader struct {
	ctx             context.Context
	writerCtx       context.Context
	cancelWriterCtx context.CancelFunc
	rc              io.ReadCloser
	bw              distribution.BlobWriter
	desc            v1.Descriptor
	remaining       int64
	repoName        reference.Named
	dgst            digest.Digest
	scheduler       *scheduler.TTLExpirationScheduler
	ttl             *time.Duration
	releaseInflight func()

	committed bool
	closed    bool
}

func (r *proxyCachingBlobReader) Descriptor() v1.Descriptor { return r.desc }

func (r *proxyCachingBlobReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		if err := r.commit(); err != nil {
			return 0, err
		}
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, readErr := r.rc.Read(p)
	if n > 0 {
		r.remaining -= int64(n)
		if _, err := r.bw.Write(p[:n]); err != nil {
			return n, err
		}
	}
	if r.remaining == 0 {
		if err := r.commit(); err != nil {
			return n, err
		}
		return n, io.EOF
	}
	return n, readErr
}

func (r *proxyCachingBlobReader) commit() error {
	if r.committed {
		return nil
	}
	if _, err := r.bw.Commit(r.writerCtx, r.desc); err != nil {
		return err
	}
	r.committed = true
	proxyMetrics.BlobPull(uint64(r.desc.Size))
	proxyMetrics.BlobPush(uint64(r.desc.Size), false)

	if r.scheduler != nil && r.ttl != nil {
		blobRef, err := reference.WithDigest(r.repoName, r.dgst)
		if err != nil {
			slog.ErrorContext(r.ctx, "error creating reference", "error", err)
			return err
		}
		if err := r.scheduler.AddBlob(blobRef, *r.ttl); err != nil {
			slog.ErrorContext(r.ctx, "error adding blob", "error", err)
			return err
		}
	}
	return nil
}

func (r *proxyCachingBlobReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	defer r.releaseInflight()
	defer r.cancelWriterCtx()

	if !r.committed {
		if err := r.bw.Cancel(r.writerCtx); err != nil {
			slog.ErrorContext(r.ctx, "error canceling blob writer", "error", err)
		}
	}
	return r.rc.Close()
}
