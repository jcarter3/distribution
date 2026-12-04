package handlers

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/registry/api/errcode"
)

// tagsDispatcher handles requests for lists of tags under a repository name.
func tagsDispatcher(ctx *Context, r *http.Request, w http.ResponseWriter) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, r, allowGet)
		return
	}

	th := tagsHandler{Context: ctx}
	th.GetTags(w, r)
}

// tagsHandler handles requests for lists of tags under a repository name.
type tagsHandler struct {
	*Context
}

type tagsAPIResponse struct {
	Name string   `json:"name"`
	Tags []string `json:"tags"`
}

// GetTags returns a json list of tags for a specific image name.
func (th *tagsHandler) GetTags(w http.ResponseWriter, r *http.Request) {
	moreEntries := false

	q := r.URL.Query()
	lastEntry := q.Get("last")

	limit := -1

	if n := q.Get("n"); n != "" {
		parsedMax, err := strconv.Atoi(n)
		if err != nil || parsedMax < 0 {
			th.Errors = append(th.Errors, errcode.ErrorCodePaginationNumberInvalid.WithDetail(map[string]int{"n": parsedMax}))
			return
		}
		limit = parsedMax
		// Per the OCI distribution-spec, a server MAY return fewer than n
		// results when a Link header is provided for continuation. Clamp to
		// MaxTags instead of rejecting oversized requests.
		if maxTags := th.App.Config.Tags.MaxTags; maxTags > 0 && limit > maxTags {
			limit = maxTags
		}
	}

	filled := make([]string, 0)
	repoName := th.RepoName.Name()

	if limit != 0 {
		var params *distribution.ListParams
		if limit > 0 || lastEntry != "" {
			queryLimit := 0
			if limit > 0 {
				queryLimit = limit
			}
			params = &distribution.ListParams{
				StartAfter: lastEntry,
				Limit:      queryLimit,
			}
		}

		for tag, err := range th.flatRegistry.Tags(th.Context, repoName, params) {
			if err != nil {
				switch err := err.(type) {
				case distribution.ErrRepositoryUnknown:
					th.Errors = append(th.Errors, errcode.ErrorCodeNameUnknown.WithDetail(map[string]string{"name": repoName}))
				default:
					th.Errors = append(th.Errors, toErrcodeErrors(err)...)
				}
				return
			}
			filled = append(filled, tag)
		}
		if limit > 0 && len(filled) == limit {
			moreEntries = true
		}
	}

	w.Header().Set("Content-Type", "application/json")

	// Add a link header if there are more entries to retrieve
	if moreEntries {
		lastEntry = filled[len(filled)-1]
		urlStr, err := createLinkEntry(r.URL.String(), limit, lastEntry)
		if err != nil {
			th.Errors = append(th.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
			return
		}
		w.Header().Set("Link", urlStr)
	}

	enc := json.NewEncoder(w)
	if err := enc.Encode(tagsAPIResponse{
		Name: repoName,
		Tags: filled,
	}); err != nil {
		th.Errors = append(th.Errors, errcode.ErrorCodeUnknown.WithDetail(err))
		return
	}
}
