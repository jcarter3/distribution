package handlers

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/manifest/manifestlist"
	"github.com/distribution/distribution/v3/manifest/ocischema"
	"github.com/distribution/distribution/v3/manifest/schema2"
	"github.com/distribution/distribution/v3/registry/api/errcode"
	"github.com/distribution/distribution/v3/registry/storage/driver"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	defaultArch         = "amd64"
	defaultOS           = "linux"
	maxManifestBodySize = 4 * 1024 * 1024
	imageClass          = "image"
)

type storageType int

const (
	manifestSchema2     storageType = iota // 0
	manifestlistSchema                     // 1
	ociSchema                              // 2
	ociImageIndexSchema                    // 3
	numStorageTypes                        // 4
)

// manifestDispatcher handles http operations on image manifests.
func manifestDispatcher(ctx *Context, r *http.Request, w http.ResponseWriter) {
	imh := manifestHandler{
		Context: ctx,
	}
	ref := getReference(ctx)
	dgst, err := digest.Parse(ref)
	if err != nil {
		if strings.ContainsRune(ref, ':') {
			// Looks like a digest but failed to parse; reject rather than treating the malformed digest as a tag name.
			ctx.Errors = append(ctx.Errors, errcode.ErrorCodeDigestInvalid.WithDetail(err))
			return
		}
		// We just have a tag
		imh.Tag = ref
	} else {
		imh.Digest = dgst
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		imh.GetManifest(w, r)
	case http.MethodPut:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
		imh.PutManifest(w, r)
	case http.MethodDelete:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
		imh.DeleteManifest(w, r)
	default:
		if ctx.readOnly {
			writeMethodNotAllowed(w, r, allowGetHead)
			return
		}
		writeMethodNotAllowed(w, r, allowManifest)
	}
}

// manifestHandler handles http operations on image manifests.
type manifestHandler struct {
	*Context

	// One of tag or digest gets set, depending on what is present in context.
	Tag    string
	Digest digest.Digest
}

// GetManifest fetches the image manifest from the storage backend, if it exists.
func (imh *manifestHandler) GetManifest(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(imh, "GetImageManifest")

	var supports [numStorageTypes]bool

	// this parsing of Accept headers is not quite as full-featured as godoc.org's parser, but we don't care about "q=" values
	// https://github.com/golang/gddo/blob/e91d4165076d7474d20abda83f92d15c7ebc3e81/httputil/header/header.go#L165-L202
	for _, acceptHeader := range r.Header["Accept"] {
		for mediaType := range strings.SplitSeq(acceptHeader, ",") {
			mt, _, err := mime.ParseMediaType(mediaType)
			if err != nil {
				continue
			}

			switch mt {
			case schema2.MediaTypeManifest:
				supports[manifestSchema2] = true
			case manifestlist.MediaTypeManifestList:
				supports[manifestlistSchema] = true
			case v1.MediaTypeImageManifest:
				supports[ociSchema] = true
			case v1.MediaTypeImageIndex:
				supports[ociImageIndexSchema] = true
			}
		}
	}

	repo := imh.RepoName.Name()

	var (
		br   distribution.BlobReader
		desc v1.Descriptor
		p    []byte
		err  error
	)

	if imh.Tag != "" {
		if r.Header.Get("If-None-Match") != "" {
			// Resolve tag first so conditional requests can return 304 without
			// reading the full manifest payload.
			desc, err = imh.flatRegistry.ResolveTag(imh, repo, imh.Tag)
			if err != nil {
				imh.appendManifestGetError(err)
				return
			}
			imh.Digest = desc.Digest
			if etagMatch(r, imh.Digest.String()) {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			br, err = imh.flatRegistry.GetManifest(imh, repo, imh.Digest)
		} else {
			br, err = imh.flatRegistry.GetTag(imh, repo, imh.Tag)
		}
		if err != nil {
			imh.appendManifestGetError(err)
			return
		}
		desc = br.Descriptor()
		imh.Digest = desc.Digest
	} else {
		if etagMatch(r, imh.Digest.String()) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		br, err = imh.flatRegistry.GetManifest(imh, repo, imh.Digest)
		if err != nil {
			imh.appendManifestGetError(err)
			return
		}
		desc = br.Descriptor()
	}
	p, err = io.ReadAll(br)
	_ = br.Close()
	if err != nil {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}

	manifestType := mediaTypeToStorageType(desc.MediaType)

	if manifestType == ociSchema && !supports[ociSchema] {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown.WithMessage("OCI manifest found, but accept header does not support OCI manifests"))
		return
	}
	if manifestType == ociImageIndexSchema && !supports[ociImageIndexSchema] {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown.WithMessage("OCI index found, but accept header does not support OCI indexes"))
		return
	}

	if imh.Tag != "" && manifestType == manifestlistSchema && !supports[manifestlistSchema] {
		// Rewrite manifest in schema1/default-platform format for old clients
		slog.InfoContext(imh, "rewriting manifest list in schema1 format to support old client", "digest", imh.Digest.String())

		manifest, _, err := distribution.UnmarshalManifest(desc.MediaType, p)
		if err != nil {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			return
		}
		manifestList, ok := manifest.(*manifestlist.DeserializedManifestList)
		if !ok {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown)
			return
		}

		var manifestDigest digest.Digest
		for _, manifestDescriptor := range manifestList.Manifests {
			if manifestDescriptor.Platform.Architecture == defaultArch && manifestDescriptor.Platform.OS == defaultOS {
				manifestDigest = manifestDescriptor.Digest
				break
			}
		}
		if manifestDigest == "" {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown)
			return
		}

		subReader, err := imh.flatRegistry.GetManifest(imh, repo, manifestDigest)
		if err != nil {
			if _, ok := err.(distribution.ErrManifestUnknownRevision); ok {
				imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown.WithDetail(err))
			} else {
				imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			}
			return
		}
		desc = subReader.Descriptor()
		p, err = io.ReadAll(subReader)
		_ = subReader.Close()
		if err != nil {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			return
		}

		if desc.MediaType == schema2.MediaTypeManifest && !supports[manifestSchema2] {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestInvalid.WithMessage("Schema 2 manifest not supported by client"))
			return
		}
		imh.Digest = manifestDigest
	}

	if l := imh.notify(r); l != nil {
		if manifest, _, err := distribution.UnmarshalManifest(desc.MediaType, p); err == nil {
			var opts []distribution.ManifestServiceOption
			if imh.Tag != "" {
				opts = append(opts, distribution.WithTag(imh.Tag))
			}
			if err := l.ManifestPulled(imh.RepoName, manifest, opts...); err != nil {
				slog.ErrorContext(imh, "error dispatching manifest pull to listener", "error", err)
			}
		}
	}

	w.Header().Set("Content-Type", desc.MediaType)
	w.Header().Set("Content-Length", strconv.Itoa(len(p)))
	w.Header().Set("Docker-Content-Digest", imh.Digest.String())
	w.Header().Set("Etag", fmt.Sprintf(`"%s"`, imh.Digest))

	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}

	if _, err := w.Write(p); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
	}
}

func (imh *manifestHandler) appendManifestGetError(err error) {
	switch err.(type) {
	case distribution.ErrTagUnknown, distribution.ErrManifestUnknownRevision:
		imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown.WithDetail(err))
	default:
		imh.Errors = append(imh.Errors, toErrcodeErrors(err)...)
	}
}

func mediaTypeToStorageType(mt string) storageType {
	switch mt {
	case v1.MediaTypeImageManifest:
		return ociSchema
	case manifestlist.MediaTypeManifestList:
		return manifestlistSchema
	case v1.MediaTypeImageIndex:
		return ociImageIndexSchema
	default:
		return manifestSchema2
	}
}

func etagMatch(r *http.Request, etag string) bool {
	for _, headerVal := range r.Header["If-None-Match"] {
		if headerVal == etag || headerVal == fmt.Sprintf(`"%s"`, etag) { // allow quoted or unquoted
			return true
		}
	}
	return false
}

// PutManifest validates and stores a manifest in the registry.
func (imh *manifestHandler) PutManifest(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(imh, "PutImageManifest")

	var jsonBuf bytes.Buffer
	if err := copyFullPayload(imh, w, r, &jsonBuf, maxManifestBodySize, "image manifest PUT"); err != nil {
		// copyFullPayload reports the error if necessary
		imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestInvalid.WithDetail(err.Error()))
		return
	}

	payload := jsonBuf.Bytes()
	mediaType := r.Header.Get("Content-Type")
	manifest, desc, err := distribution.UnmarshalManifest(mediaType, payload)
	if err != nil {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestInvalid.WithDetail(err))
		return
	}

	if imh.Digest != "" {
		if desc.Digest != imh.Digest {
			slog.ErrorContext(imh, "payload digest does not match", "got", desc.Digest, "expected", imh.Digest)
			imh.Errors = append(imh.Errors, errcode.ErrorCodeDigestInvalid)
			return
		}
	} else if imh.Tag != "" {
		imh.Digest = desc.Digest
	} else {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeTagInvalid.WithDetail("no tag or digest specified"))
		return
	}

	isAnOCIManifest := mediaType == v1.MediaTypeImageManifest || mediaType == v1.MediaTypeImageIndex
	if isAnOCIManifest {
		slog.DebugContext(imh, "Putting an OCI Manifest!")
	} else {
		slog.DebugContext(imh, "Putting a Docker Manifest!")
	}

	if err := imh.applyResourcePolicy(manifest); err != nil {
		imh.Errors = append(imh.Errors, err)
		return
	}

	var params *distribution.PushManifestParams
	if imh.Tag != "" {
		params = &distribution.PushManifestParams{
			Digest: imh.Digest,
			Tags:   []string{imh.Tag},
		}
	} else {
		params = &distribution.PushManifestParams{
			Digest: imh.Digest,
		}
	}

	_, err = imh.flatRegistry.PushManifest(imh, imh.RepoName.Name(), mediaType, payload, params)
	if err != nil {
		// TODO(stevvooe): These error handling switches really need to be
		// handled by an app global mapper.
		if errors.Is(err, distribution.ErrUnsupported) {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeUnsupported)
			return
		}
		if errors.Is(err, distribution.ErrAccessDenied) {
			imh.Errors = append(imh.Errors, errcode.ErrorCodeDenied)
			return
		}
		switch err := err.(type) {
		case distribution.ErrManifestVerification:
			for _, verificationError := range err {
				switch verificationError := verificationError.(type) {
				case distribution.ErrManifestBlobUnknown:
					imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestBlobUnknown.WithDetail(verificationError.Digest))
				case distribution.ErrManifestNameInvalid:
					imh.Errors = append(imh.Errors, errcode.ErrorCodeNameInvalid.WithDetail(err))
				case distribution.ErrManifestUnverified:
					imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnverified)
				default:
					switch verificationError {
					case digest.ErrDigestInvalidFormat, digest.ErrDigestInvalidLength, digest.ErrDigestUnsupported:
						imh.Errors = append(imh.Errors, errcode.ErrorCodeDigestInvalid)
					default:
						imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown, verificationError)
					}
				}
			}
		default:
			imh.Errors = append(imh.Errors, toErrcodeErrors(err)...)
		}
		return
	}

	if l := imh.notify(r); l != nil {
		var opts []distribution.ManifestServiceOption
		if imh.Tag != "" {
			opts = append(opts, distribution.WithTag(imh.Tag))
		}
		if err := l.ManifestPushed(imh.RepoName, manifest, opts...); err != nil {
			slog.ErrorContext(imh, "error dispatching manifest push to listener", "error", err)
		}
	}

	// Construct a canonical url for the uploaded manifest.
	ref, err := reference.WithDigest(imh.RepoName, imh.Digest)
	if err != nil {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}

	location, err := imh.getURLBuilder(r).BuildManifestURL(ref)
	if err != nil {
		// NOTE(stevvooe): Given the behavior above, this absurdly unlikely to
		// happen. We'll log the error here but proceed as if it worked. Worst
		// case, we set an empty location header.
		slog.ErrorContext(imh, "error building manifest url from digest", "error", err)
	}

	w.Header().Set("Location", location)
	w.Header().Set("Docker-Content-Digest", imh.Digest.String())
	w.WriteHeader(http.StatusCreated)

	slog.DebugContext(imh, "Succeeded in putting manifest!")
}

// applyResourcePolicy checks whether the resource class matches what has
// been authorized and allowed by the policy configuration.
func (imh *manifestHandler) applyResourcePolicy(manifest distribution.Manifest) error {
	allowedClasses := imh.App.Config.Policy.Repository.Classes
	if len(allowedClasses) == 0 {
		return nil
	}

	var class string
	switch m := manifest.(type) {
	case *schema2.DeserializedManifest:
		switch m.Config.MediaType {
		case schema2.MediaTypeImageConfig:
			class = imageClass
		case schema2.MediaTypePluginConfig:
			class = "plugin"
		default:
			return errcode.ErrorCodeDenied.WithMessage("unknown manifest class for " + m.Config.MediaType)
		}
	case *ocischema.DeserializedManifest:
		switch m.Config.MediaType {
		case v1.MediaTypeImageConfig:
			class = imageClass
		default:
			return errcode.ErrorCodeDenied.WithMessage("unknown manifest class for " + m.Config.MediaType)
		}
	}

	if class == "" {
		return nil
	}

	// Check to see if class is allowed in registry
	var allowedClass bool
	if slices.Contains(allowedClasses, class) {
		allowedClass = true
	}
	if !allowedClass {
		return errcode.ErrorCodeDenied.WithMessage(fmt.Sprintf("registry does not allow %s manifest", class))
	}

	resources := authorizedResources(imh)
	n := imh.RepoName.Name()

	var foundResource bool
	for _, r := range resources {
		if r.Name == n {
			if r.Class == "" {
				r.Class = imageClass
			}
			if r.Class == class {
				return nil
			}
			foundResource = true
		}
	}

	// resource was found but no matching class was found
	if foundResource {
		return errcode.ErrorCodeDenied.WithMessage(fmt.Sprintf("repository not authorized for %s manifest", class))
	}

	return nil
}

// DeleteManifest removes the manifest with the given digest or the tag with the given name from the registry.
func (imh *manifestHandler) DeleteManifest(w http.ResponseWriter, r *http.Request) {
	slog.DebugContext(imh, "DeleteImageManifest")

	if imh.App.isCache {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeUnsupported)
		return
	}

	if !imh.App.deleteEnabled {
		imh.Errors = append(imh.Errors, errcode.ErrorCodeUnsupported)
		return
	}

	repo := imh.RepoName.Name()

	if imh.Tag != "" {
		slog.DebugContext(imh, "DeleteImageTag")
		if err := imh.flatRegistry.DeleteTag(imh.Context, repo, imh.Tag); err != nil {
			if errors.Is(err, distribution.ErrUnsupported) {
				imh.Errors = append(imh.Errors, errcode.ErrorCodeUnsupported.WithDetail(err))
				return
			}
			switch err.(type) {
			case distribution.ErrTagUnknown, driver.PathNotFoundError:
				imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown.WithDetail(err))
			default:
				imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			}
			return
		}
		if l := imh.notify(r); l != nil {
			if err := l.TagDeleted(imh.RepoName, imh.Tag); err != nil {
				slog.ErrorContext(imh, "error dispatching tag deleted to listener", "error", err)
			}
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}

	if err := imh.flatRegistry.DeleteManifest(imh, repo, imh.Digest); err != nil {
		switch err {
		case digest.ErrDigestUnsupported, digest.ErrDigestInvalidFormat:
			imh.Errors = append(imh.Errors, errcode.ErrorCodeDigestInvalid)
			return
		case distribution.ErrBlobUnknown:
			imh.Errors = append(imh.Errors, errcode.ErrorCodeManifestUnknown)
			return
		case distribution.ErrUnsupported:
			imh.Errors = append(imh.Errors, errcode.ErrorCodeUnsupported)
			return
		default:
			imh.Errors = append(imh.Errors, errcode.ErrorCodeUnknown)
			return
		}
	}

	if l := imh.notify(r); l != nil {
		if err := l.ManifestDeleted(imh.RepoName, imh.Digest); err != nil {
			slog.ErrorContext(imh, "error dispatching manifest delete to listener", "error", err)
		}
	}

	w.WriteHeader(http.StatusAccepted)
}
