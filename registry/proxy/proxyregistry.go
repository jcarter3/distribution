package proxy

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/configuration"
	"github.com/distribution/distribution/v3/internal/client"
	"github.com/distribution/distribution/v3/internal/client/auth"
	"github.com/distribution/distribution/v3/internal/client/auth/challenge"
	"github.com/distribution/distribution/v3/internal/client/transport"
	"github.com/distribution/distribution/v3/registry/proxy/scheduler"
	"github.com/distribution/distribution/v3/registry/storage"
	"github.com/distribution/distribution/v3/registry/storage/driver"
)

var repositoryTTL = 24 * 7 * time.Hour

// proxyingRegistry fetches content from a remote registry and caches it locally.
type proxyingRegistry struct {
	*distribution.Funcs
	local             distribution.Registry // provides local registry functionality
	scheduler         *scheduler.TTLExpirationScheduler
	ttl               *time.Duration
	cacheWriteTimeout time.Duration
	rangePassthrough  bool
	remoteURL         url.URL
	authChallenger    authChallenger
	basicAuth         auth.CredentialStore
	remoteRepoFn      func(ctx context.Context, name reference.Named) (distribution.Repository, error)
}

var _ distribution.Registry = (*proxyingRegistry)(nil)

// NewRegistryPullThroughCache creates a registry acting as a pull through cache.
func NewRegistryPullThroughCache(ctx context.Context, local distribution.Registry, driver driver.StorageDriver, config configuration.Proxy) (distribution.Registry, error) {
	remoteURL, err := url.Parse(config.RemoteURL)
	if err != nil {
		return nil, err
	}

	v := storage.NewVacuum(ctx, driver)

	var s *scheduler.TTLExpirationScheduler
	var ttl *time.Duration
	if config.TTL == nil {
		// Default TTL is 7 days
		ttl = &repositoryTTL
	} else if *config.TTL > 0 {
		ttl = config.TTL
	} else {
		// TTL is disabled, never expire
		ttl = nil
	}

	// Set default cache write timeout if not specified
	cacheWriteTimeout := 5 * time.Minute
	if config.CacheWriteTimeout != nil && *config.CacheWriteTimeout > 0 {
		cacheWriteTimeout = *config.CacheWriteTimeout
	}

	if ttl != nil {
		s = scheduler.New(ctx, driver, "/scheduler-state.json")
		s.OnBlobExpire(func(ref reference.Reference) error {
			r, ok := ref.(reference.Canonical)
			if !ok {
				return fmt.Errorf("unexpected reference type : %T", ref)
			}

			// Clear the repository reference and descriptor caches
			if err := local.DeleteBlob(ctx, r.Name(), r.Digest()); err != nil {
				return err
			}

			return v.RemoveBlob(r.Digest().String())
		})

		s.OnManifestExpire(func(ref reference.Reference) error {
			r, ok := ref.(reference.Canonical)
			if !ok {
				return fmt.Errorf("unexpected reference type : %T", ref)
			}

			return local.DeleteManifest(ctx, r.Name(), r.Digest())
		})

		if err := s.Start(); err != nil {
			return nil, err
		}
	}

	cs, b, err := func() (auth.CredentialStore, auth.CredentialStore, error) {
		switch {
		case config.Exec != nil:
			cs, err := configureExecAuth(*config.Exec)
			return cs, cs, err
		default:
			return configureAuth(http.DefaultTransport, config.Username, config.Password, remoteURL)
		}
	}()
	if err != nil {
		return nil, err
	}

	pr := &proxyingRegistry{
		local:             local,
		scheduler:         s,
		ttl:               ttl,
		cacheWriteTimeout: cacheWriteTimeout,
		rangePassthrough:  config.RangePassthrough,
		remoteURL:         *remoteURL,
		authChallenger: &remoteAuthChallenger{
			remoteURL: *remoteURL,
			cm:        challenge.NewSimpleManager(),
			cs:        cs,
		},
		basicAuth: b,
	}
	pr.remoteRepoFn = pr.defaultRemoteRepository
	return pr, nil
}

func (pr *proxyingRegistry) Repositories(ctx context.Context, params *distribution.ListParams) iter.Seq2[string, error] {
	return pr.local.Repositories(ctx, params)
}

type slogDebugfAdapter struct {
	ctx context.Context
}

func (a slogDebugfAdapter) Debugf(format string, args ...any) {
	if slog.Default().Enabled(a.ctx, slog.LevelDebug) {
		slog.DebugContext(a.ctx, fmt.Sprintf(format, args...))
	}
}

func (pr *proxyingRegistry) upstreamAuthorizer(ctx context.Context, repository string, tr http.RoundTripper) transport.RequestModifier {
	tkopts := auth.TokenHandlerOptions{
		Transport:   tr,
		Credentials: pr.authChallenger.credentialStore(),
		Scopes: []auth.Scope{
			auth.RepositoryScope{
				Repository: repository,
				Actions:    []string{"pull"},
			},
		},
		Logger: slogDebugfAdapter{ctx: ctx},
	}

	return auth.NewAuthorizer(pr.authChallenger.challengeManager(),
		auth.NewTokenHandlerWithOptions(tkopts), auth.NewBasicHandler(pr.basicAuth))
}

func (pr *proxyingRegistry) defaultRemoteRepository(ctx context.Context, name reference.Named) (distribution.Repository, error) {
	tr := transport.NewTransport(http.DefaultTransport, pr.upstreamAuthorizer(ctx, name.Name(), http.DefaultTransport))
	return client.NewRepository(name, pr.remoteURL.String(), tr)
}

func (pr *proxyingRegistry) remoteRepository(ctx context.Context, repo string) (distribution.Repository, reference.Named, error) {
	named, err := reference.WithName(repo)
	if err != nil {
		return nil, nil, distribution.ErrRepositoryNameInvalid{
			Name:   repo,
			Reason: err,
		}
	}
	remoteRepo, err := pr.remoteRepoFn(ctx, named)
	if err != nil {
		return nil, nil, err
	}
	return remoteRepo, named, nil
}

type Closer interface {
	// Close release all resources used by this object
	Close() error
}

func (pr *proxyingRegistry) Close() error {
	if pr.scheduler == nil {
		return nil
	}
	return pr.scheduler.Stop()
}

// authChallenger encapsulates a request to the upstream to establish credential challenges
type authChallenger interface {
	tryEstablishChallenges(context.Context) error
	challengeManager() challenge.Manager
	credentialStore() auth.CredentialStore
}

type remoteAuthChallenger struct {
	remoteURL url.URL
	sync.Mutex
	cm challenge.Manager
	cs auth.CredentialStore
}

func (r *remoteAuthChallenger) credentialStore() auth.CredentialStore {
	return r.cs
}

func (r *remoteAuthChallenger) challengeManager() challenge.Manager {
	return challenge.NewFilteringManager(r.cm, func(c challenge.Challenge) bool {
		return !strings.EqualFold(c.Scheme, "bearer") || trustedRealm(&r.remoteURL, c.Parameters["realm"]) != nil
	})
}

// tryEstablishChallenges will attempt to get a challenge type for the upstream if none currently exist
func (r *remoteAuthChallenger) tryEstablishChallenges(ctx context.Context) error {
	r.Lock()
	defer r.Unlock()

	remoteURL := r.remoteURL
	remoteURL.Path = "/v2/"
	challenges, err := r.cm.GetChallenges(remoteURL)
	if err != nil {
		return err
	}

	if len(challenges) > 0 {
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, remoteURL.String(), nil)
	if err != nil {
		return err
	}
	resp, err := auth.NewHTTPClient(http.DefaultTransport).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := r.cm.AddResponse(resp); err != nil {
		return err
	}
	slog.InfoContext(ctx, "challenge established with upstream", "url", remoteURL.Redacted())

	return nil
}
