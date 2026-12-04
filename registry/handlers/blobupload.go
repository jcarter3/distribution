package handlers

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/registry/api/errcode"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

// blobUploadDispatcher handles the http blob upload process.
func blobUploadDispatcher(ctx *Context, r *http.Request, w http.ResponseWriter) {
	buh := blobUploadHandler{
		Context: ctx,
		UUID:    getUploadUUID(ctx),
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		buh.GetUploadStatus(w, r)
		return
	case http.MethodPost, http.MethodPatch, http.MethodPut, http.MethodDelete:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
	default:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
		writeMethodNotAllowed(w, r, allowBlobUpload)
		return
	}

	if buh.UUID != "" {
		if !buh.resumeBlobUpload(ctx, r) {
			return
		}
		defer buh.Upload.Close()
	}

	switch r.Method {
	case http.MethodPost:
		buh.StartBlobUpload(w, r)
	case http.MethodPatch:
		buh.PatchBlobData(w, r)
	case http.MethodPut:
		buh.PutBlobUploadComplete(w, r)
	case http.MethodDelete:
		buh.CancelBlobUpload(w, r)
	}
}

// blobUploadHandler handles the http blob upload process.
type blobUploadHandler struct {
	*Context

	// UUID identifies the upload instance for the current request. Using UUID
	// to key blob writers since this implementation uses UUIDs.
	UUID string

	Upload distribution.BlobWriter

	State blobUploadState
}

// StartBlobUpload begins the blob upload process and allocates a server-side
// blob writer session, optionally mounting the blob from a separate repository.
func (buh *blobUploadHandler) StartBlobUpload(w http.ResponseWriter, r *http.Request) {
	fromRepo := r.URL.Query().Get("from")
	mountDigest := r.URL.Query().Get("mount")
	repoName := buh.RepoName.Name()

	if mountDigest != "" && fromRepo != "" {
		if dgst, err := digest.Parse(mountDigest); err == nil {
			if fromRef, err := reference.WithName(fromRepo); err == nil {
				desc, err := buh.flatRegistry.MountBlob(buh, fromRepo, repoName, dgst)
				if err == nil {
					if l := buh.notify(r); l != nil {
						if err := l.BlobMounted(buh.RepoName, desc, fromRef); err != nil {
							slog.ErrorContext(buh, "error dispatching blob mount to listener", "error", err)
						}
					}
					if err := buh.writeBlobCreatedHeaders(w, r, desc); err != nil {
						buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
					}
					return
				}
				// Per the OCI distribution spec, if mounting fails, fall through
				// and initiate a regular upload session.
			}
		}
	}

	upload, err := buh.flatRegistry.PushBlobChunked(buh, repoName, 0)
	if err != nil {
		if errors.Is(err, distribution.ErrUnsupported) {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeUnsupported)
		} else {
			buh.Errors = append(buh.Errors, toErrcodeErrors(err)...)
		}
		return
	}

	buh.Upload = upload

	if err := buh.blobUploadResponse(w, r); err != nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}

	w.Header().Set("Docker-Upload-UUID", buh.Upload.ID())
	w.WriteHeader(http.StatusAccepted)
}

// GetUploadStatus returns the status of a given upload, identified by id.
func (buh *blobUploadHandler) GetUploadStatus(w http.ResponseWriter, r *http.Request) {
	if buh.Upload == nil {
		upload, err := buh.flatRegistry.PushBlobChunkedResume(buh, buh.RepoName.Name(), buh.UUID, -1, 0)
		if err != nil {
			if err == distribution.ErrBlobUploadUnknown {
				buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadUnknown.WithDetail(err))
			} else {
				buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			}
			return
		}

		buh.Upload = upload
	}

	if err := buh.blobUploadResponse(w, r); err != nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// PatchBlobData writes data to an upload.
func (buh *blobUploadHandler) PatchBlobData(w http.ResponseWriter, r *http.Request) {
	if buh.Upload == nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadUnknown)
		return
	}

	ct := r.Header.Get("Content-Type")
	if ct != "" && ct != "application/octet-stream" {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(fmt.Errorf("bad Content-Type")))
		// TODO(dmcgowan): encode error
		return
	}

	cr := r.Header.Get("Content-Range")
	cl := r.Header.Get("Content-Length")
	if cr != "" && cl != "" {
		start, end, err := parseContentRange(cr)
		if err != nil {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err.Error()))
			return
		}
		if start > end || start != buh.Upload.Size() {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeRangeInvalid)
			return
		}

		clInt, err := strconv.ParseInt(cl, 10, 64)
		if err != nil {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err.Error()))
			return
		}
		if clInt != (end-start)+1 {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeSizeInvalid)
			return
		}
	}

	if err := copyFullPayload(buh, w, r, buh.Upload, -1, "blob PATCH"); err != nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err.Error()))
		return
	}

	if err := buh.blobUploadResponse(w, r); err != nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}

	w.WriteHeader(http.StatusAccepted)
}

// PutBlobUploadComplete takes the final request of a blob upload. The
// request may include all the blob data or no blob data. Any data
// provided is received and verified. If successful, the blob is linked
// into the blob store and 201 Created is returned with the canonical
// url of the blob.
func (buh *blobUploadHandler) PutBlobUploadComplete(w http.ResponseWriter, r *http.Request) {
	if buh.Upload == nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadUnknown)
		return
	}
	defer buh.Upload.Close()

	cr := r.Header.Get("Content-Range")
	cl := r.Header.Get("Content-Length")
	if cr != "" && cl != "" {
		start, end, err := parseContentRange(cr)
		if err != nil {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err.Error()))
			return
		}
		if start > end || start != buh.Upload.Size() {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeRangeInvalid)
			return
		}

		clInt, err := strconv.ParseInt(cl, 10, 64)
		if err != nil {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err.Error()))
			return
		}
		if clInt != (end-start)+1 {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeSizeInvalid)
			return
		}
	}

	dgstStr := r.FormValue("digest") // TODO(stevvooe): Support multiple digest parameters!

	if dgstStr == "" {
		// no digest? return error, but allow retry.
		buh.Errors = append(buh.Errors, errcode.ErrorCodeDigestInvalid.WithDetail("digest missing"))
		return
	}

	dgst, err := digest.Parse(dgstStr)
	if err != nil {
		// no digest? return error, but allow retry.
		buh.Errors = append(buh.Errors, errcode.ErrorCodeDigestInvalid.WithDetail("digest parsing failed"))
		return
	}

	if err := copyFullPayload(buh, w, r, buh.Upload, -1, "blob PUT"); err != nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err.Error()))
		return
	}

	desc, err := buh.Upload.Commit(buh, v1.Descriptor{
		Digest: dgst,

		// TODO(stevvooe): This isn't wildly important yet, but we should
		// really set the mediatype. For now, we can let the backend take care
		// of this.
	})
	if err != nil {
		switch err := err.(type) {
		case distribution.ErrBlobInvalidDigest:
			buh.Errors = append(buh.Errors, errcode.ErrorCodeDigestInvalid.WithDetail(err))
		case errcode.Error:
			buh.Errors = append(buh.Errors, err)
		default:
			switch err {
			case distribution.ErrAccessDenied:
				buh.Errors = append(buh.Errors, errcode.ErrorCodeDenied)
			case distribution.ErrUnsupported:
				buh.Errors = append(buh.Errors, errcode.ErrorCodeUnsupported)
			case distribution.ErrBlobInvalidLength, distribution.ErrBlobDigestUnsupported:
				buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadInvalid.WithDetail(err))
			default:
				slog.ErrorContext(buh, "unknown error completing upload", "error", err)
				buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			}

		}

		// Clean up the backend blob data if there was an error.
		if err := buh.Upload.Cancel(buh); err != nil {
			// If the cleanup fails, all we can do is observe and report.
			slog.ErrorContext(buh, "error canceling upload after error", "error", err)
		}

		return
	}

	if l := buh.notify(r); l != nil {
		if err := l.BlobPushed(buh.RepoName, desc); err != nil {
			slog.ErrorContext(buh, "error dispatching blob push to listener", "error", err)
		}
	}

	if err := buh.writeBlobCreatedHeaders(w, r, desc); err != nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}
}

// CancelBlobUpload cancels an in-progress upload of a blob.
func (buh *blobUploadHandler) CancelBlobUpload(w http.ResponseWriter, r *http.Request) {
	if buh.Upload == nil {
		buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadUnknown)
		return
	}
	defer buh.Upload.Close()

	w.Header().Set("Docker-Upload-UUID", buh.UUID)
	if err := buh.Upload.Cancel(buh); err != nil {
		slog.ErrorContext(buh, "error encountered canceling upload", "error", err)
		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
	}

	w.WriteHeader(http.StatusNoContent)
}

func (buh *blobUploadHandler) resumeBlobUpload(ctx *Context, r *http.Request) bool {
	state, err := hmacKey(ctx.Config.HTTP.Secret).unpackUploadState(r.FormValue("_state"))
	if err != nil {
		slog.InfoContext(ctx, "error resolving upload", "error", err)
		buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadInvalid.WithDetail(err))
		return false
	}
	buh.State = state

	repoName := ctx.RepoName.Name()
	if state.Name != repoName {
		slog.InfoContext(ctx, "mismatched repository name in upload state", "state_name", state.Name, "repo", repoName)
		buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadInvalid.WithDetail(err))
		return false
	}

	if state.UUID != buh.UUID {
		slog.InfoContext(ctx, "mismatched uuid in upload state", "state_uuid", state.UUID, "uuid", buh.UUID)
		buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadInvalid.WithDetail(err))
		return false
	}

	upload, err := ctx.flatRegistry.PushBlobChunkedResume(buh, repoName, buh.UUID, state.Offset, 0)
	if err != nil {
		slog.ErrorContext(ctx, "error resolving upload", "error", err)
		if err == distribution.ErrBlobUploadUnknown {
			buh.Errors = append(buh.Errors, errcode.ErrorCodeBlobUploadUnknown.WithDetail(err))
			return false
		}

		buh.Errors = append(buh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return false
	}
	buh.Upload = upload

	if size := upload.Size(); size != buh.State.Offset {
		slog.ErrorContext(ctx, "upload resumed at wrong offset", "size", size, "offset", buh.State.Offset)
		buh.Errors = append(buh.Errors, errcode.ErrorCodeRangeInvalid.WithDetail(err))
		_ = upload.Close()
		return false
	}
	return true
}

// blobUploadResponse provides a standard request for uploading blobs and
// chunk responses. This sets the correct headers but the response status is
// left to the caller.
func (buh *blobUploadHandler) blobUploadResponse(w http.ResponseWriter, r *http.Request) error {
	// TODO(stevvooe): Need a better way to manage the upload state automatically.
	buh.State.Name = buh.RepoName.Name()
	buh.State.UUID = buh.Upload.ID()
	if err := buh.Upload.Close(); err != nil {
		return err
	}
	buh.State.Offset = buh.Upload.Size()
	buh.State.StartedAt = buh.Upload.StartedAt()

	token, err := hmacKey(buh.Config.HTTP.Secret).packUploadState(buh.State)
	if err != nil {
		slog.InfoContext(buh, "error building upload state token", "error", err)
		return err
	}

	uploadURL, err := buh.getURLBuilder(r).BuildBlobUploadChunkURL(
		buh.RepoName, buh.Upload.ID(),
		url.Values{
			"_state": []string{token},
		})
	if err != nil {
		slog.InfoContext(buh, "error building upload url", "error", err)
		return err
	}

	endRange := buh.Upload.Size()
	if endRange > 0 {
		endRange = endRange - 1
	}

	w.Header().Set("Docker-Upload-UUID", buh.UUID)
	w.Header().Set("Location", uploadURL)

	w.Header().Set("Content-Length", "0")
	w.Header().Set("Range", fmt.Sprintf("0-%d", endRange))

	return nil
}

// writeBlobCreatedHeaders writes the standard headers describing a newly
// created blob. A 201 Created is written as well as the canonical URL and
// blob digest.
func (buh *blobUploadHandler) writeBlobCreatedHeaders(w http.ResponseWriter, r *http.Request, desc v1.Descriptor) error {
	ref, err := reference.WithDigest(buh.RepoName, desc.Digest)
	if err != nil {
		return err
	}
	blobURL, err := buh.getURLBuilder(r).BuildBlobURL(ref)
	if err != nil {
		return err
	}

	w.Header().Set("Location", blobURL)
	w.Header().Set("Content-Length", "0")
	w.Header().Set("Docker-Content-Digest", desc.Digest.String())
	w.WriteHeader(http.StatusCreated)
	return nil
}
