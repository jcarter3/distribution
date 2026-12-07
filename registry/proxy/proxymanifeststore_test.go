package proxy

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/manifest/schema2"
	"github.com/distribution/distribution/v3/registry/proxy/scheduler"
	"github.com/distribution/distribution/v3/registry/storage"
	"github.com/distribution/distribution/v3/registry/storage/cache/memory"
	"github.com/distribution/distribution/v3/registry/storage/driver/inmemory"
	"github.com/distribution/distribution/v3/testutil"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

type statsManifest struct {
	manifests distribution.ManifestService
	stats     map[string]int
}

func (sm statsManifest) Exists(ctx context.Context, dgst digest.Digest) (bool, error) {
	sm.stats["exists"]++
	return sm.manifests.Exists(ctx, dgst)
}

func (sm statsManifest) Get(ctx context.Context, dgst digest.Digest, options ...distribution.ManifestServiceOption) (distribution.Manifest, error) {
	sm.stats["get"]++
	return sm.manifests.Get(ctx, dgst, options...)
}

func (sm statsManifest) Put(ctx context.Context, manifest distribution.Manifest, options ...distribution.ManifestServiceOption) (digest.Digest, error) {
	sm.stats["put"]++
	return sm.manifests.Put(ctx, manifest, options...)
}

func (sm statsManifest) Delete(ctx context.Context, dgst digest.Digest) error {
	sm.stats["delete"]++
	return sm.manifests.Delete(ctx, dgst)
}

type statsLocalRegistry struct {
	distribution.Registry
	stats map[string]int
}

func (s *statsLocalRegistry) ResolveManifest(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	s.stats["resolve"]++
	return s.Registry.ResolveManifest(ctx, repo, dgst)
}

func (s *statsLocalRegistry) GetManifest(ctx context.Context, repo string, dgst digest.Digest) (distribution.BlobReader, error) {
	s.stats["get"]++
	return s.Registry.GetManifest(ctx, repo, dgst)
}

func (s *statsLocalRegistry) PushManifest(ctx context.Context, repo string, mediaType string, payload []byte, params *distribution.PushManifestParams) (v1.Descriptor, error) {
	s.stats["put"]++
	return s.Registry.PushManifest(ctx, repo, mediaType, payload, params)
}

type manifestStoreTestEnv struct {
	manifestDigest digest.Digest
	manifestSize   uint64
	proxy          *proxyingRegistry
	localStats     map[string]int
	remoteStats    map[string]int
}

func newManifestStoreTestEnv(t *testing.T, name, tag string) *manifestStoreTestEnv {
	t.Helper()
	ctx := context.Background()

	truthRegistry, err := storage.NewRegistry(ctx, inmemory.New(),
		storage.BlobDescriptorCacheProvider(memory.NewInMemoryBlobDescriptorCacheProvider(memory.UnlimitedSize)))
	if err != nil {
		t.Fatalf("error creating registry: %v", err)
	}
	nameRef, err := reference.WithName(name)
	if err != nil {
		t.Fatalf("error parsing reference: %v", err)
	}
	truthRepo, err := truthRegistry.Repository(ctx, nameRef)
	if err != nil {
		t.Fatalf("unexpected error getting repo: %v", err)
	}
	tr, err := truthRepo.Manifests(ctx)
	if err != nil {
		t.Fatal(err)
	}
	truthManifests := statsManifest{
		manifests: tr,
		stats:     make(map[string]int),
	}

	manifestDigest, manifestSize, err := populateRepo(ctx, t, truthRepo, name, tag)
	if err != nil {
		t.Fatal(err)
	}

	localFlat, err := storage.NewFlatRegistry(ctx, inmemory.New(),
		storage.BlobDescriptorCacheProvider(memory.NewInMemoryBlobDescriptorCacheProvider(memory.UnlimitedSize)),
		storage.EnableRedirect, storage.DisableDigestResumption)
	if err != nil {
		t.Fatalf("error creating registry: %v", err)
	}
	localStats := make(map[string]int)
	local := &statsLocalRegistry{Registry: localFlat, stats: localStats}

	s := scheduler.New(ctx, inmemory.New(), "/scheduler-state.json")
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })
	ttl := 24 * time.Hour
	pr := &proxyingRegistry{
		local:          local,
		scheduler:      s,
		ttl:            &ttl,
		authChallenger: &mockChallenger{},
		remoteRepoFn: func(context.Context, reference.Named) (distribution.Repository, error) {
			return &mockRemoteRepo{
				manifests: truthManifests,
				tags:      truthRepo.Tags(ctx),
			}, nil
		},
	}

	return &manifestStoreTestEnv{
		manifestDigest: manifestDigest,
		manifestSize:   manifestSize,
		proxy:          pr,
		localStats:     localStats,
		remoteStats:    truthManifests.stats,
	}
}

func populateRepo(ctx context.Context, t *testing.T, repository distribution.Repository, name, tag string) (manifestDigest digest.Digest, manifestSize uint64, _ error) {
	t.Helper()
	layers := make([]v1.Descriptor, 0, 2)
	for range 2 {
		rs, dgst, err := testutil.CreateRandomTarFile()
		if err != nil {
			t.Fatalf("error creating random layer: %v", err)
		}
		wr, err := repository.Blobs(ctx).Create(ctx)
		if err != nil {
			t.Fatalf("error creating layer upload: %v", err)
		}
		size, err := io.Copy(wr, rs)
		if err != nil {
			t.Fatalf("error copying to upload: %v", err)
		}
		desc, err := wr.Commit(ctx, v1.Descriptor{Digest: dgst})
		if err != nil {
			t.Fatalf("error committing upload: %v", err)
		}
		desc.Size = size
		desc.MediaType = schema2.MediaTypeLayer
		layers = append(layers, desc)
	}

	cfgPayload := []byte(`{"architecture":"amd64","os":"linux"}`)
	cfgDesc, err := repository.Blobs(ctx).Put(ctx, schema2.MediaTypeImageConfig, cfgPayload)
	if err != nil {
		t.Fatalf("error putting config: %v", err)
	}

	m := schema2.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: schema2.MediaTypeManifest,
		Config:    cfgDesc,
		Layers:    layers,
	}
	dm, err := schema2.FromStruct(m)
	if err != nil {
		t.Fatalf("error creating schema2 manifest: %v", err)
	}
	_, payload, err := dm.Payload()
	if err != nil {
		t.Fatalf("error getting manifest payload: %v", err)
	}

	ms, err := repository.Manifests(ctx)
	if err != nil {
		t.Fatalf("error getting manifest service: %v", err)
	}
	dgst, err := ms.Put(ctx, dm)
	if err != nil {
		t.Fatalf("error putting manifest: %v", err)
	}
	if err := repository.Tags(ctx).Tag(ctx, tag, v1.Descriptor{Digest: dgst}); err != nil {
		t.Fatalf("error tagging manifest: %v", err)
	}
	return dgst, uint64(len(payload)), nil
}

// TestProxyManifests contains basic acceptance tests for pull-through behavior.
func TestProxyManifests(t *testing.T) {
	name := "foo/bar"
	env := newManifestStoreTestEnv(t, name, "latest")
	ctx := context.Background()

	// Resolve - must check local and remote.
	if _, err := env.proxy.ResolveManifest(ctx, name, env.manifestDigest); err != nil {
		t.Fatalf("error resolving manifest: %v", err)
	}
	if env.localStats["resolve"] != 1 || env.remoteStats["get"] != 1 {
		t.Errorf("Unexpected resolve counts: local=%v remote=%v", env.localStats, env.remoteStats)
	}
	if env.proxy.authChallenger.(*mockChallenger).count != 1 {
		t.Fatalf("Expected 1 auth challenge, got %#v", env.proxy.authChallenger)
	}

	// Get - should succeed and pull manifest into local.
	br, err := env.proxy.GetManifest(ctx, name, env.manifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	_ = br.Close()

	if env.localStats["get"] != 1 || env.remoteStats["get"] != 2 || env.localStats["put"] != 1 {
		t.Errorf("Unexpected counts after cold get: local=%v remote=%v", env.localStats, env.remoteStats)
	}
	if env.proxy.authChallenger.(*mockChallenger).count != 2 {
		t.Fatalf("Expected 2 auth challenges, got %#v", env.proxy.authChallenger)
	}

	// Resolve - should only go to local.
	if _, err := env.proxy.ResolveManifest(ctx, name, env.manifestDigest); err != nil {
		t.Fatal(err)
	}
	if env.localStats["resolve"] != 2 || env.remoteStats["get"] != 2 {
		t.Errorf("Unexpected counts after warm resolve: local=%v remote=%v", env.localStats, env.remoteStats)
	}
	if env.proxy.authChallenger.(*mockChallenger).count != 2 {
		t.Fatalf("Expected 2 auth challenges, got %#v", env.proxy.authChallenger)
	}

	// Get proxied - won't require another auth challenge.
	br, err = env.proxy.GetManifest(ctx, name, env.manifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	_ = br.Close()
	if env.proxy.authChallenger.(*mockChallenger).count != 2 {
		t.Fatalf("Expected 2 auth challenges, got %#v", env.proxy.authChallenger)
	}
}

func TestProxyManifestsWithoutScheduler(t *testing.T) {
	name := "foo/bar"
	env := newManifestStoreTestEnv(t, name, "latest")
	env.proxy.scheduler = nil
	ctx := context.Background()

	if _, err := env.proxy.ResolveManifest(ctx, name, env.manifestDigest); err != nil {
		t.Fatalf("error resolving manifest: %v", err)
	}
	br, err := env.proxy.GetManifest(ctx, name, env.manifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	_ = br.Close()
}

func TestProxyManifestsMetrics(t *testing.T) {
	proxyMetrics = &proxyMetricsCollector{}
	name := "foo/bar"
	env := newManifestStoreTestEnv(t, name, "latest")
	ctx := context.Background()

	br, err := env.proxy.GetManifest(ctx, name, env.manifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	_ = br.Close()

	if proxyMetrics.manifestMetrics.Requests != 1 || proxyMetrics.manifestMetrics.Hits != 0 || proxyMetrics.manifestMetrics.Misses != 1 {
		t.Errorf("Unexpected cold metrics: %+v", proxyMetrics.manifestMetrics)
	}
	if proxyMetrics.manifestMetrics.BytesPulled != env.manifestSize || proxyMetrics.manifestMetrics.BytesPushed != env.manifestSize {
		t.Errorf("Unexpected cold bytes: %+v (want %d)", proxyMetrics.manifestMetrics, env.manifestSize)
	}

	br, err = env.proxy.GetManifest(ctx, name, env.manifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	_ = br.Close()

	if proxyMetrics.manifestMetrics.Requests != 2 || proxyMetrics.manifestMetrics.Hits != 1 || proxyMetrics.manifestMetrics.Misses != 1 {
		t.Errorf("Unexpected warm metrics: %+v", proxyMetrics.manifestMetrics)
	}
	if proxyMetrics.manifestMetrics.BytesPulled != env.manifestSize || proxyMetrics.manifestMetrics.BytesPushed != env.manifestSize*2 {
		t.Errorf("Unexpected warm bytes: %+v", proxyMetrics.manifestMetrics)
	}
}
