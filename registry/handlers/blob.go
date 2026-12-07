package handlers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/registry/api/errcode"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

const blobCacheControlMaxAge = 365 * 24 * time.Hour

// blobRangePasser is an optional capability implemented by backends (such as
// the pull-through proxy) that can relay uncached HTTP Range requests directly
// to an upstream without populating the local cache.
type blobRangePasser interface {
	ServeBlobRange(ctx context.Context, w http.ResponseWriter, r *http.Request, repo string, dgst digest.Digest) (v1.Descriptor, bool, error)
}

// blobDispatcher handles http blob requests.
func blobDispatcher(ctx *Context, r *http.Request, w http.ResponseWriter) {
	dgst, err := getDigest(ctx)
	if err != nil {
		ctx.Errors = append(ctx.Errors, errcode.ErrorCodeDigestInvalid.WithDetail(err))
		return
	}

	bh := blobHandler{
		Context: ctx,
		Digest:  dgst,
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		bh.GetBlob(w, r)
	case http.MethodDelete:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
		bh.DeleteBlob(w, r)
	default:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
		writeMethodNotAllowed(w, r, allowBlob)
	}
}

// blobHandler serves http blob requests.
type blobHandler struct {
	*Context

	Digest digest.Digest
}

// GetBlob fetches the binary data from backend storage and returns it in the
// response.
func (bh *blobHandler) GetBlob(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(bh, "GetBlob")

	repo := bh.RepoName.Name()

	if r.Method == http.MethodHead {
		desc, err := bh.registry.ResolveBlob(bh, repo, bh.Digest)
		if err != nil {
			bh.appendBlobError(err)
			return
		}
		if redir, ok := distribution.As[distribution.BlobRedirecter](bh.registry); ok {
			redirectURL, err := redir.RedirectBlob(r, repo, desc)
			if err != nil {
				bh.appendBlobError(err)
				return
			}
			if redirectURL != "" {
				http.Redirect(w, r, redirectURL, http.StatusTemporaryRedirect)
				bh.notifyBlobPulled(r, desc)
				return
			}
		}

		setBlobResponseHeaders(w, desc)
		w.Header().Set("Accept-Ranges", "bytes")
		if etagMatch(r, desc.Digest.String()) {
			w.WriteHeader(http.StatusNotModified)
		} else {
			w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
			w.WriteHeader(http.StatusOK)
		}
		bh.notifyBlobPulled(r, desc)
		return
	}

	if r.Header.Get("Range") != "" {
		if rp, ok := distribution.As[blobRangePasser](bh.registry); ok {
			desc, served, err := rp.ServeBlobRange(bh, w, r, repo, bh.Digest)
			if err != nil {
				slog.DebugContext(bh, "unexpected error serving blob range", "error", err)
				bh.appendBlobError(err)
				return
			}
			if served {
				if bh.Value("http.response.status") != http.StatusRequestedRangeNotSatisfiable {
					bh.notifyBlobPulled(r, desc)
				}
				return
			}
		}
	}

	if redir, ok := distribution.As[distribution.BlobRedirecter](bh.registry); ok {
		desc, err := bh.registry.ResolveBlob(bh, repo, bh.Digest)
		if err != nil {
			bh.appendBlobError(err)
			return
		}
		redirectURL, err := redir.RedirectBlob(r, repo, desc)
		if err != nil {
			bh.appendBlobError(err)
			return
		}
		if redirectURL != "" {
			http.Redirect(w, r, redirectURL, http.StatusTemporaryRedirect)
			bh.notifyBlobPulled(r, desc)
			return
		}
	}

	br, err := bh.registry.GetBlob(bh, repo, bh.Digest)
	if err != nil {
		slog.DebugContext(bh, "unexpected error getting blob HTTP handler", "error", err)
		bh.appendBlobError(err)
		return
	}
	defer br.Close()

	desc := br.Descriptor()

	var rs io.ReadSeeker
	if u, ok := br.(interface{ Unwrap() io.ReadSeekCloser }); ok {
		rs = u.Unwrap()
	} else if r, ok := br.(io.ReadSeeker); ok {
		rs = r
	}

	if rs != nil {
		setBlobResponseHeaders(w, desc)
		http.ServeContent(w, r, desc.Digest.String(), time.Time{}, rs)
	} else {
		if err := copyBlobResponse(w, br, desc); err != nil {
			slog.DebugContext(bh, "unexpected error streaming blob", "error", err)
			bh.appendBlobError(err)
			return
		}
	}

	if bh.Value("http.response.status") != http.StatusRequestedRangeNotSatisfiable {
		bh.notifyBlobPulled(r, desc)
	}
}

type lazyBlobHeaderWriter struct {
	w       http.ResponseWriter
	desc    v1.Descriptor
	written bool
}

func (lw *lazyBlobHeaderWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if !lw.written {
		setBlobResponseHeaders(lw.w, lw.desc)
		lw.w.Header().Set("Content-Length", strconv.FormatInt(lw.desc.Size, 10))
		lw.written = true
	}
	return lw.w.Write(p)
}

func copyBlobResponse(w http.ResponseWriter, br io.Reader, desc v1.Descriptor) error {
	lw := &lazyBlobHeaderWriter{w: w, desc: desc}
	if _, err := io.Copy(lw, br); err != nil {
		// If headers were already committed, don't append a JSON error body.
		if lw.written {
			return nil
		}
		return err
	}
	if !lw.written {
		setBlobResponseHeaders(w, desc)
		w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
		w.WriteHeader(http.StatusOK)
	}
	return nil
}

func setBlobResponseHeaders(w http.ResponseWriter, desc v1.Descriptor) {
	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, desc.Digest))
	w.Header().Set("Cache-Control", fmt.Sprintf("max-age=%.f", blobCacheControlMaxAge.Seconds()))
	if w.Header().Get("Docker-Content-Digest") == "" {
		w.Header().Set("Docker-Content-Digest", desc.Digest.String())
	}
	if w.Header().Get("Content-Type") == "" {
		if desc.MediaType != "" {
			w.Header().Set("Content-Type", desc.MediaType)
		} else {
			w.Header().Set("Content-Type", "application/octet-stream")
		}
	}
}

func (bh *blobHandler) appendBlobError(err error) {
	if errors.Is(err, distribution.ErrBlobUnknown) {
		bh.Errors = append(bh.Errors, errcode.ErrorCodeBlobUnknown.WithDetail(bh.Digest))
	} else {
		bh.Errors = append(bh.Errors, toErrcodeErrors(err)...)
	}
}

func (bh *blobHandler) notifyBlobPulled(r *http.Request, desc v1.Descriptor) {
	if l := bh.notify(r); l != nil {
		if err := l.BlobPulled(bh.RepoName, desc); err != nil {
			slog.ErrorContext(bh, "error dispatching layer pull to listener", "error", err)
		}
	}
}

// DeleteBlob deletes a layer blob
func (bh *blobHandler) DeleteBlob(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(bh, "DeleteBlob")

	err := bh.registry.DeleteBlob(bh, bh.RepoName.Name(), bh.Digest)
	if err != nil {
		switch {
		case errors.Is(err, distribution.ErrUnsupported):
			bh.Errors = append(bh.Errors, errcode.ErrorCodeUnsupported)
			return
		case errors.Is(err, distribution.ErrBlobUnknown):
			bh.Errors = append(bh.Errors, errcode.ErrorCodeBlobUnknown)
			return
		default:
			if _, ok := err.(distribution.ErrRepositoryNameInvalid); ok {
				bh.Errors = append(bh.Errors, errcode.ErrorCodeNameInvalid.WithDetail(err))
				return
			}
			bh.Errors = append(bh.Errors, err)
			slog.ErrorContext(bh, "unknown error deleting blob", "error", err)
			return
		}
	}

	if l := bh.notify(r); l != nil {
		if err := l.BlobDeleted(bh.RepoName, bh.Digest); err != nil {
			slog.ErrorContext(bh, "error dispatching layer delete to listener", "error", err)
		}
	}

	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusAccepted)
}
