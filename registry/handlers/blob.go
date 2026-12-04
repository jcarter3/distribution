package handlers

import (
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

// GetBlob fetches the binary data from backend storage returns it in the
// response.
func (bh *blobHandler) GetBlob(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(bh, "GetBlob")

	// Legacy fallback for pull-through proxy / repository middleware until
	// migrated to distribution.Registry.
	if bh.Repository != nil {
		bh.getBlobLegacy(w, r)
		return
	}

	repo := bh.RepoName.Name()

	if redir, ok := distribution.As[distribution.BlobRedirecter](bh.flatRegistry); ok {
		desc, err := bh.flatRegistry.ResolveBlob(bh, repo, bh.Digest)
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

	br, err := bh.flatRegistry.GetBlob(bh, repo, bh.Digest)
	if err != nil {
		slog.DebugContext(bh, "unexpected error getting blob HTTP handler", "error", err)
		bh.appendBlobError(err)
		return
	}
	defer br.Close()

	desc := br.Descriptor()
	setBlobResponseHeaders(w, desc)

	var rs io.ReadSeeker
	if u, ok := br.(interface{ Unwrap() io.ReadSeekCloser }); ok {
		rs = u.Unwrap()
	} else if r, ok := br.(io.ReadSeeker); ok {
		rs = r
	}

	if rs != nil {
		http.ServeContent(w, r, desc.Digest.String(), time.Time{}, rs)
	} else if r.Method == http.MethodHead {
		if etagMatch(r, desc.Digest.String()) {
			w.WriteHeader(http.StatusNotModified)
		} else {
			w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
			w.WriteHeader(http.StatusOK)
		}
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
		_, _ = io.Copy(w, br)
	}

	if bh.Value("http.response.status") != http.StatusRequestedRangeNotSatisfiable {
		bh.notifyBlobPulled(r, desc)
	}
}

func (bh *blobHandler) getBlobLegacy(w http.ResponseWriter, r *http.Request) {
	blobs := bh.Repository.Blobs(bh)
	desc, err := blobs.Stat(bh, bh.Digest)
	if err != nil {
		bh.appendBlobError(err)
		return
	}

	if err := blobs.ServeBlob(bh, w, r, desc.Digest); err != nil {
		slog.DebugContext(bh, "unexpected error getting blob HTTP handler", "error", err)
		bh.appendBlobError(err)
		return
	}
	if bh.Value("http.response.status") != http.StatusRequestedRangeNotSatisfiable {
		bh.notifyBlobPulled(r, desc)
	}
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

	var err error
	if bh.Repository != nil {
		err = bh.Repository.Blobs(bh).Delete(bh, bh.Digest)
	} else {
		err = bh.flatRegistry.DeleteBlob(bh, bh.RepoName.Name(), bh.Digest)
	}
	if err != nil {
		switch err {
		case distribution.ErrUnsupported:
			bh.Errors = append(bh.Errors, errcode.ErrorCodeUnsupported)
			return
		case distribution.ErrBlobUnknown:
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
