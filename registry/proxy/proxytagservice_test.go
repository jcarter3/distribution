package proxy

import (
	"context"
	"iter"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/reference"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

type mockTagStore struct {
	mapping map[string]v1.Descriptor
	sync.Mutex
	distribution.TagService
}

func (m *mockTagStore) Get(ctx context.Context, tag string) (v1.Descriptor, error) {
	m.Lock()
	defer m.Unlock()

	if d, ok := m.mapping[tag]; ok {
		return d, nil
	}
	return v1.Descriptor{}, distribution.ErrTagUnknown{}
}

func (m *mockTagStore) Tag(ctx context.Context, tag string, desc v1.Descriptor) error {
	m.Lock()
	defer m.Unlock()

	m.mapping[tag] = desc
	return nil
}

func (m *mockTagStore) Untag(ctx context.Context, tag string) error {
	m.Lock()
	defer m.Unlock()

	if _, ok := m.mapping[tag]; ok {
		delete(m.mapping, tag)
		return nil
	}
	return distribution.ErrTagUnknown{}
}

func (m *mockTagStore) All(ctx context.Context) ([]string, error) {
	m.Lock()
	defer m.Unlock()

	tags := make([]string, 0, len(m.mapping))
	for tag := range m.mapping {
		tags = append(tags, tag)
	}

	return tags, nil
}

func (m *mockTagStore) Lookup(ctx context.Context, digest distribution.Descriptor) ([]string, error) {
	panic("not implemented")
}

func (m *mockTagStore) List(ctx context.Context, limit int, last string) ([]string, error) {
	m.Lock()
	defer m.Unlock()
	tags := make([]string, 0, len(m.mapping))
	for tag := range m.mapping {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	var result []string
	for _, tag := range tags {
		if tag > last {
			if limit > 0 && len(result) >= limit {
				break
			}
			result = append(result, tag)
		}
	}
	return result, nil
}

type mockTagRegistry struct {
	*distribution.Funcs
	tags *mockTagStore
}

func (m *mockTagRegistry) ResolveTag(ctx context.Context, _ string, tag string) (v1.Descriptor, error) {
	return m.tags.Get(ctx, tag)
}

func (m *mockTagRegistry) DeleteTag(ctx context.Context, _ string, tag string) error {
	return m.tags.Untag(ctx, tag)
}

func (m *mockTagRegistry) Tags(ctx context.Context, _ string, params *distribution.ListParams) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		limit := -1
		last := ""
		if params != nil {
			last = params.StartAfter
			if params.Limit > 0 {
				limit = params.Limit
			}
		}
		tags, err := m.tags.List(ctx, limit, last)
		if err != nil {
			yield("", err)
			return
		}
		for _, tag := range tags {
			if !yield(tag, nil) {
				return
			}
		}
	}
}

type mockRemoteRepo struct {
	distribution.Repository
	tags      distribution.TagService
	manifests distribution.ManifestService
	blobs     distribution.BlobStore
}

func (m *mockRemoteRepo) Tags(context.Context) distribution.TagService { return m.tags }
func (m *mockRemoteRepo) Manifests(context.Context, ...distribution.ManifestServiceOption) (distribution.ManifestService, error) {
	return m.manifests, nil
}
func (m *mockRemoteRepo) Blobs(context.Context) distribution.BlobStore { return m.blobs }

func testProxyTags(local, remote map[string]v1.Descriptor) (*proxyingRegistry, *mockTagStore, *mockTagStore) {
	if local == nil {
		local = make(map[string]v1.Descriptor)
	}
	if remote == nil {
		remote = make(map[string]v1.Descriptor)
	}
	localTags := &mockTagStore{mapping: local}
	remoteTags := &mockTagStore{mapping: remote}
	pr := &proxyingRegistry{
		local:          &mockTagRegistry{tags: localTags},
		authChallenger: &mockChallenger{},
		remoteRepoFn: func(context.Context, reference.Named) (distribution.Repository, error) {
			return &mockRemoteRepo{tags: remoteTags}, nil
		},
	}
	return pr, localTags, remoteTags
}

func collectTags(t *testing.T, seq iter.Seq2[string, error]) []string {
	t.Helper()
	var out []string
	for tag, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, tag)
	}
	return out
}

func TestGet(t *testing.T) {
	remoteDesc := v1.Descriptor{Size: 42}
	remoteTag := "remote"
	pr, localTags, remoteTags := testProxyTags(map[string]v1.Descriptor{remoteTag: remoteDesc}, nil)

	ctx := context.Background()
	repo := "foo/bar"

	// Falls back to local tag when missing from remote.
	d, err := pr.ResolveTag(ctx, repo, remoteTag)
	if err != nil {
		t.Fatal(err)
	}
	if pr.authChallenger.(*mockChallenger).count != 1 {
		t.Fatalf("Expected 1 auth challenge call, got %#v", pr.authChallenger)
	}
	if !reflect.DeepEqual(d, remoteDesc) {
		t.Fatal("unable to get local fallback tag")
	}

	// Manually overwrite remote tag.
	newRemoteDesc := v1.Descriptor{Size: 43}
	if err := remoteTags.Tag(ctx, remoteTag, newRemoteDesc); err != nil {
		t.Fatal(err)
	}

	d, err = pr.ResolveTag(ctx, repo, remoteTag)
	if err != nil {
		t.Fatal(err)
	}
	if pr.authChallenger.(*mockChallenger).count != 2 {
		t.Fatalf("Expected 2 auth challenge calls, got %#v", pr.authChallenger)
	}
	if !reflect.DeepEqual(d, newRemoteDesc) {
		t.Fatal("unable to get updated remote tag")
	}

	// DeleteTag removes locally without affecting remote.
	if err := pr.DeleteTag(ctx, repo, remoteTag); err != nil {
		t.Fatal(err)
	}
	if _, err := localTags.Get(ctx, remoteTag); err == nil {
		t.Fatal("Expected error getting deleted local tag")
	}
	if _, err := remoteTags.Get(ctx, remoteTag); err != nil {
		t.Fatal("remote tag should not be untagged with DeleteTag")
	}

	// Remote tag is still resolved from upstream.
	if _, err := pr.ResolveTag(ctx, repo, remoteTag); err != nil {
		t.Fatal("untagged tag should still resolve from remote")
	}
	if pr.authChallenger.(*mockChallenger).count != 3 {
		t.Fatalf("Expected 3 auth challenge calls, got %#v", pr.authChallenger)
	}

	// Add another tag and verify listing + pagination.
	if err := remoteTags.Tag(ctx, "funtag", v1.Descriptor{Size: 42}); err != nil {
		t.Fatal(err)
	}

	all := collectTags(t, pr.Tags(ctx, repo, nil))
	if len(all) != 2 || all[0] != "funtag" || all[1] != "remote" {
		t.Fatalf("Unexpected tags returned from Tags(nil): %v", all)
	}

	list := collectTags(t, pr.Tags(ctx, repo, &distribution.ListParams{Limit: 1}))
	if len(list) != 1 || list[0] != "funtag" {
		t.Fatalf("Unexpected tags returned from Tags(limit=1): %v", list)
	}

	list2 := collectTags(t, pr.Tags(ctx, repo, &distribution.ListParams{Limit: 1, StartAfter: "funtag"}))
	if len(list2) != 1 || list2[0] != "remote" {
		t.Fatalf("Unexpected tags returned from Tags(limit=1, last=funtag): %v", list2)
	}

	if pr.authChallenger.(*mockChallenger).count != 6 {
		t.Fatalf("Expected 6 auth challenge calls, got %#v", pr.authChallenger)
	}
}
