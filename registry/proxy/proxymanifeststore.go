package proxy

import (
	"context"
	"errors"
	"io"
	"iter"
	"log/slog"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/reference"
)

// ResolveManifest checks local storage first, falling back to upstream on a miss.
func (pr *proxyingRegistry) ResolveManifest(ctx context.Context, repo string, dgst digest.Digest) (v1.Descriptor, error) {
	if desc, err := pr.local.ResolveManifest(ctx, repo, dgst); err == nil {
		return desc, nil
	}

	if err := pr.authChallenger.tryEstablishChallenges(ctx); err != nil {
		return v1.Descriptor{}, err
	}

	remoteRepo, _, err := pr.remoteRepository(ctx, repo)
	if err != nil {
		return v1.Descriptor{}, err
	}
	ms, err := remoteRepo.Manifests(ctx)
	if err != nil {
		return v1.Descriptor{}, err
	}
	m, err := ms.Get(ctx, dgst)
	if err != nil {
		return v1.Descriptor{}, err
	}
	mt, payload, err := m.Payload()
	if err != nil {
		return v1.Descriptor{}, err
	}
	return v1.Descriptor{
		MediaType: mt,
		Digest:    dgst,
		Size:      int64(len(payload)),
	}, nil
}

// GetManifest returns a manifest from local cache or fetches and caches it from upstream.
func (pr *proxyingRegistry) GetManifest(ctx context.Context, repo string, dgst digest.Digest) (distribution.BlobReader, error) {
	return pr.getManifest(ctx, repo, dgst, nil)
}

func (pr *proxyingRegistry) getManifest(ctx context.Context, repo string, dgst digest.Digest, tags []string) (distribution.BlobReader, error) {
	if br, err := pr.local.GetManifest(ctx, repo, dgst); err == nil {
		desc := br.Descriptor()
		proxyMetrics.ManifestPush(uint64(desc.Size), true)
		if len(tags) > 0 {
			payload, readErr := io.ReadAll(br)
			_ = br.Close()
			if readErr != nil {
				return nil, readErr
			}
			_, err = pr.local.PushManifest(ctx, repo, desc.MediaType, payload, &distribution.PushManifestParams{
				Tags:                  tags,
				SkipLayerVerification: true,
			})
			if err != nil {
				return nil, err
			}
			return distribution.NewBytesBlobReader(desc, payload), nil
		}
		return br, nil
	}

	if err := pr.authChallenger.tryEstablishChallenges(ctx); err != nil {
		return nil, err
	}

	remoteRepo, named, err := pr.remoteRepository(ctx, repo)
	if err != nil {
		return nil, err
	}
	ms, err := remoteRepo.Manifests(ctx)
	if err != nil {
		return nil, err
	}
	m, err := ms.Get(ctx, dgst)
	if err != nil {
		return nil, err
	}
	mt, payload, err := m.Payload()
	if err != nil {
		return nil, err
	}

	proxyMetrics.ManifestPush(uint64(len(payload)), false)
	proxyMetrics.ManifestPull(uint64(len(payload)))

	_, err = pr.local.PushManifest(ctx, repo, mt, payload, &distribution.PushManifestParams{
		Tags:                  tags,
		SkipLayerVerification: true,
	})
	if err != nil {
		return nil, err
	}

	if pr.scheduler != nil && pr.ttl != nil {
		repoBlob, err := reference.WithDigest(named, dgst)
		if err != nil {
			slog.ErrorContext(ctx, "error creating reference", "error", err)
			return nil, err
		}
		if err := pr.scheduler.AddManifest(repoBlob, *pr.ttl); err != nil {
			slog.ErrorContext(ctx, "error adding manifest", "error", err)
			return nil, err
		}
	}

	desc := v1.Descriptor{
		MediaType: mt,
		Digest:    dgst,
		Size:      int64(len(payload)),
	}
	return distribution.NewBytesBlobReader(desc, payload), nil
}

// ResolveTag resolves a tag from upstream first, falling back to local cache if
// upstream is unavailable.
func (pr *proxyingRegistry) ResolveTag(ctx context.Context, repo string, tag string) (v1.Descriptor, error) {
	if err := pr.authChallenger.tryEstablishChallenges(ctx); err == nil {
		if remoteRepo, _, err := pr.remoteRepository(ctx, repo); err == nil {
			if desc, err := remoteRepo.Tags(ctx).Get(ctx, tag); err == nil {
				return desc, nil
			}
		}
	}
	return pr.local.ResolveTag(ctx, repo, tag)
}

// GetTag resolves a tag from upstream first, fetches/caches the manifest and
// tag locally, and falls back to local cache if upstream is unavailable.
func (pr *proxyingRegistry) GetTag(ctx context.Context, repo string, tag string) (distribution.BlobReader, error) {
	if err := pr.authChallenger.tryEstablishChallenges(ctx); err == nil {
		if remoteRepo, _, err := pr.remoteRepository(ctx, repo); err == nil {
			if desc, err := remoteRepo.Tags(ctx).Get(ctx, tag); err == nil {
				return pr.getManifest(ctx, repo, desc.Digest, []string{tag})
			}
		}
	}
	return pr.local.GetTag(ctx, repo, tag)
}

// DeleteTag untags locally.
func (pr *proxyingRegistry) DeleteTag(ctx context.Context, repo string, tag string) error {
	return pr.local.DeleteTag(ctx, repo, tag)
}

// Tags lists tags from upstream first, falling back to local cache if upstream
// is unavailable.
func (pr *proxyingRegistry) Tags(ctx context.Context, repo string, params *distribution.ListParams) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		var startAfter string
		listLimit := -1
		if params != nil {
			startAfter = params.StartAfter
			if params.Limit > 0 {
				listLimit = params.Limit
			}
		}

		if err := pr.authChallenger.tryEstablishChallenges(ctx); err == nil {
			if remoteRepo, _, err := pr.remoteRepository(ctx, repo); err == nil {
				tags, err := remoteRepo.Tags(ctx).List(ctx, listLimit, startAfter)
				if err == nil || errors.Is(err, io.EOF) {
					for _, tag := range tags {
						if !yield(tag, nil) {
							return
						}
					}
					return
				}
			}
		}

		for tag, err := range pr.local.Tags(ctx, repo, params) {
			if !yield(tag, err) {
				return
			}
		}
	}
}
