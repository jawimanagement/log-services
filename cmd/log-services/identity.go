package main

import (
	"context"

	configapp "github.com/jawimanagement/log-services/internal/application/peerconfig"
	peerapp "github.com/jawimanagement/log-services/internal/application/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/postgres"
)

// registryIdentity adds the scoring registry fingerprint to the service store's setup-probe reply.
// Every other authentication and identity check remains the store's own implementation.
type registryIdentity struct {
	*postgres.Store
	registry *postgres.AuthorityRegistry
}

// Identity reports the configured-authority fingerprint only after the store has rechecked the probe credential.
func (r registryIdentity) Identity(ctx context.Context, actor peerapp.Principal) (configapp.Identity, error) {
	result, err := r.Store.Identity(ctx, actor)
	if err != nil {
		return result, err
	}
	result.AuthorityFingerprint, err = r.registry.AuthorityFingerprint(ctx)
	return result, err
}
