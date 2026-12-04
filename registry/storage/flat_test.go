package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/distribution/distribution/v3"
	_ "github.com/distribution/distribution/v3/manifest/ocischema"
	"github.com/distribution/distribution/v3/registry/storage/driver/inmemory"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestFlatRegistryRoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	reg, err := NewFlatRegistry(ctx, inmemory.New(), EnableDelete)
	if err != nil {
		t.Fatalf("NewFlatRegistry: %v", err)
	}

	// 1. Push & resolve & read blob (full + range).
	configBytes := []byte(`{"architecture":"amd64","os":"linux"}`)
	configDesc := v1.Descriptor{
		MediaType: v1.MediaTypeImageConfig,
		Digest:    digest.FromBytes(configBytes),
		Size:      int64(len(configBytes)),
	}
	pushed, err := reg.PushBlob(ctx, "app/one", configDesc, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("PushBlob: %v", err)
	}
	if pushed.Digest != configDesc.Digest || pushed.Size != configDesc.Size {
		t.Fatalf("PushBlob desc = %+v, want digest=%s size=%d", pushed, configDesc.Digest, configDesc.Size)
	}

	resolved, err := reg.ResolveBlob(ctx, "app/one", configDesc.Digest)
	if err != nil {
		t.Fatalf("ResolveBlob: %v", err)
	}
	if resolved.Digest != configDesc.Digest || resolved.Size != configDesc.Size {
		t.Fatalf("ResolveBlob = %+v", resolved)
	}

	br, err := reg.GetBlob(ctx, "app/one", configDesc.Digest)
	if err != nil {
		t.Fatalf("GetBlob: %v", err)
	}
	gotBlob, err := io.ReadAll(br)
	br.Close()
	if err != nil {
		t.Fatalf("ReadAll GetBlob: %v", err)
	}
	if !bytes.Equal(gotBlob, configBytes) {
		t.Fatalf("GetBlob content mismatch")
	}

	rbr, err := reg.GetBlobRange(ctx, "app/one", configDesc.Digest, 2, 12)
	if err != nil {
		t.Fatalf("GetBlobRange: %v", err)
	}
	gotRange, err := io.ReadAll(rbr)
	rbr.Close()
	if err != nil {
		t.Fatalf("ReadAll GetBlobRange: %v", err)
	}
	if string(gotRange) != string(configBytes[2:14]) {
		t.Fatalf("GetBlobRange = %q, want %q", gotRange, configBytes[2:14])
	}

	// 2. Chunked upload + resume.
	bw, err := reg.PushBlobChunked(ctx, "app/one", 0)
	if err != nil {
		t.Fatalf("PushBlobChunked: %v", err)
	}
	layerPart1 := []byte("layer-part-1-")
	layerPart2 := []byte("layer-part-2")
	if _, err := bw.Write(layerPart1); err != nil {
		t.Fatalf("Write part1: %v", err)
	}
	uploadID := bw.ID()
	if err := bw.Close(); err != nil {
		t.Fatalf("Close part1: %v", err)
	}

	bw2, err := reg.PushBlobChunkedResume(ctx, "app/one", uploadID, int64(len(layerPart1)), 0)
	if err != nil {
		t.Fatalf("PushBlobChunkedResume: %v", err)
	}
	if _, err := bw2.Write(layerPart2); err != nil {
		t.Fatalf("Write part2: %v", err)
	}
	fullLayer := append(append([]byte{}, layerPart1...), layerPart2...)
	layerDesc := v1.Descriptor{
		MediaType: v1.MediaTypeImageLayer,
		Digest:    digest.FromBytes(fullLayer),
		Size:      int64(len(fullLayer)),
	}
	if _, err := bw2.Commit(ctx, layerDesc); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 3. Cross-repo mount (and push config + manifest to app/two so catalog lists both).
	mounted, err := reg.MountBlob(ctx, "app/one", "app/two", layerDesc.Digest)
	if err != nil {
		t.Fatalf("MountBlob: %v", err)
	}
	if mounted.Digest != layerDesc.Digest {
		t.Fatalf("MountBlob digest = %s, want %s", mounted.Digest, layerDesc.Digest)
	}
	if _, err := reg.MountBlob(ctx, "app/one", "app/two", configDesc.Digest); err != nil {
		t.Fatalf("MountBlob config: %v", err)
	}

	// 4. Push, resolve, get manifest by digest and by tag.
	manifestObj := v1.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: v1.MediaTypeImageManifest,
		Config:    configDesc,
		Layers:    []v1.Descriptor{layerDesc},
	}
	manifestBytes, err := json.Marshal(manifestObj)
	if err != nil {
		t.Fatal(err)
	}
	mDesc, err := reg.PushManifest(ctx, "app/one", v1.MediaTypeImageManifest, manifestBytes, &distribution.PushManifestParams{
		Tags: []string{"v1", "latest"},
	})
	if err != nil {
		t.Fatalf("PushManifest: %v", err)
	}
	if mDesc.Digest != digest.FromBytes(manifestBytes) {
		t.Fatalf("PushManifest digest = %s, want %s", mDesc.Digest, digest.FromBytes(manifestBytes))
	}
	if _, err := reg.PushManifest(ctx, "app/two", v1.MediaTypeImageManifest, manifestBytes, &distribution.PushManifestParams{
		Tags: []string{"latest"},
	}); err != nil {
		t.Fatalf("PushManifest app/two: %v", err)
	}

	resolvedTag, err := reg.ResolveTag(ctx, "app/one", "v1")
	if err != nil {
		t.Fatalf("ResolveTag: %v", err)
	}
	if resolvedTag.Digest != mDesc.Digest || resolvedTag.MediaType != v1.MediaTypeImageManifest {
		t.Fatalf("ResolveTag = %+v, want %+v", resolvedTag, mDesc)
	}

	mr, err := reg.GetTag(ctx, "app/one", "latest")
	if err != nil {
		t.Fatalf("GetTag: %v", err)
	}
	gotManifest, err := io.ReadAll(mr)
	mr.Close()
	if err != nil {
		t.Fatalf("ReadAll GetTag: %v", err)
	}
	if !bytes.Equal(gotManifest, manifestBytes) {
		t.Fatalf("GetTag payload mismatch")
	}

	// 5. List tags with pagination.
	allTags := make([]string, 0, 2)
	for tag, err := range reg.Tags(ctx, "app/one", nil) {
		if err != nil {
			t.Fatalf("Tags: %v", err)
		}
		allTags = append(allTags, tag)
	}
	if !reflect.DeepEqual(allTags, []string{"latest", "v1"}) {
		t.Fatalf("Tags = %v, want [latest v1]", allTags)
	}

	pagedTags := make([]string, 0, 1)
	for tag, err := range reg.Tags(ctx, "app/one", &distribution.ListParams{StartAfter: "latest", Limit: 1}) {
		if err != nil {
			t.Fatalf("Tags paged: %v", err)
		}
		pagedTags = append(pagedTags, tag)
	}
	if !reflect.DeepEqual(pagedTags, []string{"v1"}) {
		t.Fatalf("Tags paged = %v, want [v1]", pagedTags)
	}

	// 6. List repositories.
	repos := make([]string, 0, 2)
	for repo, err := range reg.Repositories(ctx, nil) {
		if err != nil {
			t.Fatalf("Repositories: %v", err)
		}
		repos = append(repos, repo)
	}
	if !reflect.DeepEqual(repos, []string{"app/one", "app/two"}) {
		t.Fatalf("Repositories = %v, want [app/one app/two]", repos)
	}

	// 7. Referrers currently returns ErrUnsupported.
	for _, err := range reg.Referrers(ctx, "app/one", mDesc.Digest, nil) {
		if !errors.Is(err, distribution.ErrUnsupported) {
			t.Fatalf("Referrers err = %v, want ErrUnsupported", err)
		}
	}

	// 8. Delete tag, manifest, blob.
	if err := reg.DeleteTag(ctx, "app/one", "v1"); err != nil {
		t.Fatalf("DeleteTag: %v", err)
	}
	if _, err := reg.ResolveTag(ctx, "app/one", "v1"); err == nil {
		t.Fatal("expected error resolving deleted tag")
	}
	if err := reg.DeleteManifest(ctx, "app/one", mDesc.Digest); err != nil {
		t.Fatalf("DeleteManifest: %v", err)
	}
	if err := reg.DeleteBlob(ctx, "app/one", layerDesc.Digest); err != nil {
		t.Fatalf("DeleteBlob: %v", err)
	}
}
