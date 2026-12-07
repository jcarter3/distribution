package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/internal/client/auth"
	"github.com/distribution/distribution/v3/internal/client/auth/challenge"
	"github.com/distribution/distribution/v3/registry/proxy/scheduler"
	"github.com/distribution/distribution/v3/registry/storage"
	"github.com/distribution/distribution/v3/registry/storage/cache/memory"
	"github.com/distribution/distribution/v3/registry/storage/driver/filesystem"
	"github.com/distribution/distribution/v3/registry/storage/driver/inmemory"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

var (
	sbsMu      sync.Mutex
	randSource rand.Rand
)

func init() {
	randSource = *rand.New(rand.NewSource(42))
}

type mockChallenger struct {
	sync.Mutex
	count int
}

func (m *mockChallenger) tryEstablishChallenges(context.Context) error {
	m.Lock()
	m.count++
	m.Unlock()
	return nil
}

func (m *mockChallenger) challengeManager() challenge.Manager   { return nil }
func (m *mockChallenger) credentialStore() auth.CredentialStore { return nil }

type statsBlobRegistry struct {
	distribution.Registry
	stats map[string]int
}

func (s *statsBlobRegistry) ResolveBlob(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	sbsMu.Lock()
	s.stats["resolve"]++
	sbsMu.Unlock()
	return s.Registry.ResolveBlob(ctx, repo, dgst)
}

func (s *statsBlobRegistry) GetBlob(ctx context.Context, repo string, dgst digest.Digest) (distribution.BlobReader, error) {
	sbsMu.Lock()
	s.stats["get"]++
	sbsMu.Unlock()
	return s.Registry.GetBlob(ctx, repo, dgst)
}

func (s *statsBlobRegistry) PushBlobChunked(ctx context.Context, repo string, chunkSize int) (distribution.BlobWriter, error) {
	sbsMu.Lock()
	s.stats["create"]++
	sbsMu.Unlock()
	return s.Registry.PushBlobChunked(ctx, repo, chunkSize)
}

type testEnv struct {
	proxy       *proxyingRegistry
	repo        string
	localStats  map[string]int
	remoteBlobs distribution.BlobStore
	remoteStats map[string]int
	inRemote    []v1.Descriptor
	numUnique   int
	ctx         context.Context
}

func makeTestEnv(t *testing.T, name string) *testEnv {
	t.Helper()
	ctx := context.Background()

	nameRef, err := reference.WithName(name)
	if err != nil {
		t.Fatalf("error parsing reference: %v", err)
	}

	localDir := t.TempDir()
	truthDir := t.TempDir()

	localDriver, err := filesystem.FromParameters(map[string]any{"rootdirectory": localDir})
	if err != nil {
		t.Fatalf("unable to create filesystem driver: %s", err)
	}
	localFlat, err := storage.NewFlatRegistry(ctx, localDriver,
		storage.BlobDescriptorCacheProvider(memory.NewInMemoryBlobDescriptorCacheProvider(memory.UnlimitedSize)),
		storage.EnableRedirect, storage.DisableDigestResumption)
	if err != nil {
		t.Fatalf("error creating registry: %v", err)
	}
	localStats := make(map[string]int)
	local := &statsBlobRegistry{Registry: localFlat, stats: localStats}

	truthDriver, err := filesystem.FromParameters(map[string]any{"rootdirectory": truthDir})
	if err != nil {
		t.Fatalf("unable to create filesystem driver: %s", err)
	}
	truthRegistry, err := storage.NewRegistry(ctx, truthDriver,
		storage.BlobDescriptorCacheProvider(memory.NewInMemoryBlobDescriptorCacheProvider(memory.UnlimitedSize)))
	if err != nil {
		t.Fatalf("error creating registry: %v", err)
	}
	truthRepo, err := truthRegistry.Repository(ctx, nameRef)
	if err != nil {
		t.Fatalf("unexpected error getting repo: %v", err)
	}
	remoteStats := make(map[string]int)
	remoteBlobs := truthRepo.Blobs(ctx)

	s := scheduler.New(ctx, inmemory.New(), "/scheduler-state.json")
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })
	ttl := 24 * time.Hour

	te := &testEnv{
		repo:        name,
		localStats:  localStats,
		remoteBlobs: remoteBlobs,
		remoteStats: remoteStats,
		ctx:         ctx,
	}
	te.proxy = &proxyingRegistry{
		local:             local,
		scheduler:         s,
		ttl:               &ttl,
		cacheWriteTimeout: 5 * time.Minute,
		authChallenger:    &mockChallenger{},
		remoteRepoFn: func(context.Context, reference.Named) (distribution.Repository, error) {
			return &mockRemoteRepo{blobs: te.remoteBlobs}, nil
		},
	}
	return te
}

func makeBlob(size int) []byte {
	blob := make([]byte, size)
	for i := range size {
		blob[i] = byte('A' + randSource.Int()%48)
	}
	return blob
}

func populate(t *testing.T, te *testEnv, blobCount, size, numUnique int) {
	t.Helper()
	var inRemote []v1.Descriptor
	for range numUnique {
		data := makeBlob(size)
		for j := 0; j < blobCount/numUnique; j++ {
			desc, err := te.remoteBlobs.Put(te.ctx, "application/octet-stream", data)
			if err != nil {
				t.Fatalf("Put in store: %v", err)
			}
			inRemote = append(inRemote, desc)
		}
	}
	te.inRemote = inRemote
	te.numUnique = numUnique
}

func fetchBlob(ctx context.Context, reg distribution.Registry, repo string, dgst digest.Digest) (v1.Descriptor, []byte, error) {
	br, err := reg.GetBlob(ctx, repo, dgst)
	if err != nil {
		return v1.Descriptor{}, nil, err
	}
	defer br.Close()
	data, err := io.ReadAll(br)
	return br.Descriptor(), data, err
}

func TestProxyStoreGet(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	populate(t, te, 1, 10, 1)

	desc, data, err := fetchBlob(te.ctx, te.proxy, te.repo, te.inRemote[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	if digest.FromBytes(data) != te.inRemote[0].Digest || desc.Size != 10 {
		t.Fatalf("unexpected blob: desc=%+v len=%d", desc, len(data))
	}
	if te.localStats["create"] != 1 {
		t.Errorf("expected 1 local cache write, got %v", te.localStats)
	}

	// Second fetch should hit local cache.
	_, data2, err := fetchBlob(te.ctx, te.proxy, te.repo, te.inRemote[0].Digest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, data2) {
		t.Fatal("cached blob mismatch")
	}
	if te.localStats["create"] != 1 {
		t.Errorf("expected no second cache write, got %v", te.localStats)
	}
}

func TestProxyStoreGetWithoutScheduler(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	te.proxy.scheduler = nil
	populate(t, te, 1, 10, 1)

	if _, _, err := fetchBlob(te.ctx, te.proxy, te.repo, te.inRemote[0].Digest); err != nil {
		t.Fatal(err)
	}
}

func TestProxyStoreStat(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	populate(t, te, 1, 10, 1)

	for _, desc := range te.inRemote {
		got, err := te.proxy.ResolveBlob(te.ctx, te.repo, desc.Digest)
		if err != nil {
			t.Fatalf("error resolving blob: %v", err)
		}
		if got.Digest != desc.Digest || got.Size != desc.Size {
			t.Fatalf("unexpected descriptor: got %+v want %+v", got, desc)
		}
	}

	if te.proxy.authChallenger.(*mockChallenger).count != len(te.inRemote) {
		t.Fatalf("Unexpected auth challenge count, got %#v", te.proxy.authChallenger)
	}
}

func TestProxyStoreEmptyAndSmallBlobs(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "empty", data: []byte{}},
		{name: "one byte", data: []byte("x")},
		{name: "65 bytes", data: []byte(strings.Repeat("x", 65))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := makeTestEnv(t, "foo/bar")
			desc, err := te.remoteBlobs.Put(te.ctx, "application/octet-stream", tc.data)
			if err != nil {
				t.Fatal(err)
			}

			coldDesc, coldBody, err := fetchBlob(te.ctx, te.proxy, te.repo, desc.Digest)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(coldBody, tc.data) || coldDesc.Digest != desc.Digest || coldDesc.Size != int64(len(tc.data)) {
				t.Fatalf("cold fetch mismatch: desc=%+v body=%q", coldDesc, coldBody)
			}

			warmDesc, warmBody, err := fetchBlob(te.ctx, te.proxy, te.repo, desc.Digest)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(warmBody, tc.data) || warmDesc.Digest != desc.Digest || warmDesc.Size != int64(len(tc.data)) {
				t.Fatalf("warm fetch mismatch: desc=%+v body=%q", warmDesc, warmBody)
			}
		})
	}
}

type emptyRemoteBlobStore struct {
	distribution.BlobStore
	openErr error
}

func (s emptyRemoteBlobStore) Open(context.Context, digest.Digest) (io.ReadSeekCloser, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return os.Open(os.DevNull)
}

func TestProxyStoreInflightBlob(t *testing.T) {
	openErr := errors.New("cannot open upstream blob")
	for _, tc := range []struct {
		name    string
		content string
		openErr error
		wantErr error
	}{
		{name: "open fails", content: "blob", openErr: openErr, wantErr: openErr},
		{name: "empty blob"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := makeTestEnv(t, "foo/bar")
			desc, err := te.remoteBlobs.Put(te.ctx, "application/octet-stream", []byte(tc.content))
			if err != nil {
				t.Fatal(err)
			}
			te.remoteBlobs = emptyRemoteBlobStore{BlobStore: te.remoteBlobs, openErr: tc.openErr}
			mu.Lock()
			inflight[desc.Digest] = struct{}{}
			mu.Unlock()
			t.Cleanup(func() {
				mu.Lock()
				delete(inflight, desc.Digest)
				mu.Unlock()
			})

			gotDesc, body, err := fetchBlob(te.ctx, te.proxy, te.repo, desc.Digest)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("GetBlob error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil {
				if len(body) != 0 || gotDesc.Digest != desc.Digest || gotDesc.Size != 0 {
					t.Errorf("unexpected empty blob result: desc=%+v body=%q", gotDesc, body)
				}
			}
		})
	}
}

func TestProxyStoreServeHighConcurrency(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	populate(t, te, 1, 1024, 1)
	testProxyStoreServe(t, te, 32)
}

func TestProxyStoreServeMany(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	populate(t, te, 32, 1024, 32)
	testProxyStoreServe(t, te, 4)
}

func TestProxyStoreServeBig(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	populate(t, te, 1, 1024*1024*2, 1)
	testProxyStoreServe(t, te, 4)
}

func TestProxyStoreServeMetrics(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	blobSize := 200
	blobCount := 10
	populate(t, te, blobCount, blobSize, blobCount)

	proxyMetrics = &proxyMetricsCollector{}
	testProxyStoreServe(t, te, 1)

	expected := Metrics{
		Requests:    uint64(blobCount * 2),
		Hits:        uint64(blobCount),
		Misses:      uint64(blobCount),
		BytesPushed: uint64(blobSize * blobCount * 2),
		BytesPulled: uint64(blobSize * blobCount),
	}
	if proxyMetrics.blobMetrics != expected {
		t.Errorf("blobMetrics = %+v, want %+v", proxyMetrics.blobMetrics, expected)
	}
}

func TestProxyStoreServeMetricsConcurrent(t *testing.T) {
	te := makeTestEnv(t, "foo/bar")
	blobSize := 200
	blobCount := 10
	numClients := 4
	populate(t, te, blobCount, blobSize, blobCount)

	proxyMetrics = &proxyMetricsCollector{}
	testProxyStoreServe(t, te, numClients)

	totalRequests := uint64(blobCount*numClients + blobCount)
	if proxyMetrics.blobMetrics.Requests != totalRequests {
		t.Errorf("Expected blobMetrics.Requests %d but got %d", totalRequests, proxyMetrics.blobMetrics.Requests)
	}
	if proxyMetrics.blobMetrics.Hits+proxyMetrics.blobMetrics.Misses != totalRequests {
		t.Errorf("Expected Hits+Misses=%d got %d", totalRequests, proxyMetrics.blobMetrics.Hits+proxyMetrics.blobMetrics.Misses)
	}
	if proxyMetrics.blobMetrics.Hits < uint64(blobCount) {
		t.Errorf("Expected Hits >= %d got %d", blobCount, proxyMetrics.blobMetrics.Hits)
	}
	if proxyMetrics.blobMetrics.Misses < uint64(blobCount) {
		t.Errorf("Expected Misses >= %d got %d", blobCount, proxyMetrics.blobMetrics.Misses)
	}
	expectedPushed := uint64(blobSize*blobCount*numClients + blobSize*blobCount)
	if proxyMetrics.blobMetrics.BytesPushed != expectedPushed {
		t.Errorf("Expected BytesPushed %d got %d", expectedPushed, proxyMetrics.blobMetrics.BytesPushed)
	}
}

func testProxyStoreServe(t *testing.T, te *testEnv, numClients int) {
	t.Helper()
	var wg sync.WaitGroup
	descHitMap := make(map[digest.Digest]bool)
	var hitLock sync.Mutex

	for _, remoteBlob := range te.inRemote {
		descHitMap[remoteBlob.Digest] = true
	}

	for range numClients {
		wg.Go(func() {
			for _, remoteBlob := range te.inRemote {
				desc, bodyBytes, err := fetchBlob(te.ctx, te.proxy, te.repo, remoteBlob.Digest)
				if err != nil {
					t.Error(err)
					return
				}
				localDigest := digest.FromBytes(bodyBytes)
				if localDigest != remoteBlob.Digest || desc.Digest != remoteBlob.Digest {
					t.Errorf("Mismatching blob fetch from proxy")
					return
				}
				if _, err := te.proxy.local.ResolveBlob(te.ctx, te.repo, remoteBlob.Digest); err == nil {
					hitLock.Lock()
					delete(descHitMap, remoteBlob.Digest)
					hitLock.Unlock()
				}
			}
		})
	}
	wg.Wait()

	if len(descHitMap) != 0 {
		t.Fatalf("Expected all blobs to be cached locally, missing: %v", descHitMap)
	}

	// Second pass: all clients should hit local cache.
	for _, remoteBlob := range te.inRemote {
		_, bodyBytes, err := fetchBlob(te.ctx, te.proxy, te.repo, remoteBlob.Digest)
		if err != nil {
			t.Fatal(err)
		}
		if digest.FromBytes(bodyBytes) != remoteBlob.Digest {
			t.Fatalf("Mismatching cached blob")
		}
	}
}
