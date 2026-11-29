package peerconfig

import (
	"context"
	"slices"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// ActivationRequest names the exact verified draft revision. CloudGeneration is required only when this
// centralized node pulls from a cloud peer; the cloud operator reads it from the subscriber's subscription.
type ActivationRequest struct {
	RevisionID      string  `json:"revision_id"`
	CloudGeneration *uint64 `json:"cloud_generation"`
}

// ActivationWrite is the fully validated command handed to storage after live identity verification.
type ActivationWrite struct {
	PeerID, RevisionID, CredentialID string
	Scopes                           []domain.Scope
	OriginNodeIDs                    []string
	CloudSubscription                bool
	PullSubscriptionID               string
	PullGeneration                   uint64
	ActorID                          string
}

// ActivationResult reports which immutable revisions now authorize this peer.
type ActivationResult struct {
	RouteRevisionID        string  `json:"route_revision_id"`
	GrantRevisionID        string  `json:"grant_revision_id"`
	SubscriptionGeneration *uint64 `json:"subscription_generation"`
	PullID                 *string `json:"pull_id"`
}

// ActivationStore commits routes, grants and cloud feeds atomically with peer enablement and its audit.
type ActivationStore interface {
	ActivatePeer(context.Context, ActivationWrite) (ActivationResult, error)
}

// ActivatePeer enables one verified peer. It requires local peer mode, planning owners for every selected
// event, the shared catalog in scope, both credentials and a fresh identity/registry check.
func (s *Service) ActivatePeer(ctx context.Context, id string, input ActivationRequest, actor string) (ActivationResult, error) {
	store, ok := s.Store.(ActivationStore)
	if !ok {
		return ActivationResult{}, &Error{Status: 503, Code: "ACTIVATION_UNAVAILABLE", Message: "Peer activation is unavailable in this service"}
	}
	if !idPattern.MatchString(id) || !idPattern.MatchString(input.RevisionID) || !idPattern.MatchString(actor) {
		return ActivationResult{}, invalid("Invalid peer or revision")
	}
	draft, err := s.Store.LoadPeerDraft(ctx, id)
	if err != nil {
		return ActivationResult{}, err
	}
	view := draft.View
	if view.RevisionID != input.RevisionID {
		return ActivationResult{}, &Error{Status: 409, Code: "REVISION_CHANGED", Message: "Reload the changed peer configuration"}
	}
	if view.Enabled || view.Revoked {
		return ActivationResult{}, &Error{Status: 409, Code: "PEER_NOT_ACTIVATABLE", Message: "Only a paused, unrevoked peer can be activated"}
	}
	if draft.CredentialID == "" || !view.HasInboundToken {
		return ActivationResult{}, &Error{Status: 409, Code: "CREDENTIALS_REQUIRED", Message: "Save the recipient's credential and issue an incoming credential first"}
	}
	if !slices.Contains(view.EventIDs, domain.CatalogScopeID) {
		return ActivationResult{}, &Error{Status: 409, Code: "CATALOG_SCOPE_REQUIRED", Message: "Include the shared catalog scope in this peer's selections"}
	}
	if err := s.activationReady(ctx, view.EventIDs); err != nil {
		return ActivationResult{}, err
	}
	local, err := s.Store.ReadConfiguration(ctx)
	if err != nil {
		return ActivationResult{}, err
	}
	write := ActivationWrite{PeerID: id, RevisionID: input.RevisionID, CredentialID: draft.CredentialID, OriginNodeIDs: view.OriginNodeIDs, ActorID: actor}
	for _, event := range view.EventIDs {
		write.Scopes = append(write.Scopes, domain.Scope{EventID: event, AllArenas: true})
	}
	localCaps := []domain.Capability{}
	if local.Local != nil {
		localCaps = local.Local.Capabilities
	}
	write.CloudSubscription = slices.Contains(localCaps, domain.Cloud) && slices.Contains(view.Capabilities, domain.Centralized)
	if slices.Contains(view.Capabilities, domain.Cloud) && slices.Contains(localCaps, domain.Centralized) {
		if input.CloudGeneration == nil || *input.CloudGeneration < 1 || *input.CloudGeneration > domain.MaxVersion {
			return ActivationResult{}, invalid("Enter the subscription generation shown on the cloud installation for this node")
		}
		write.PullSubscriptionID, write.PullGeneration = s.SourceID, *input.CloudGeneration
	} else if input.CloudGeneration != nil {
		return ActivationResult{}, invalid("A cloud generation applies only when this centralized node pulls from a cloud peer")
	}
	// Re-verify the live recipient and registry immediately before granting access; record the observation.
	result, err := s.TestPeer(ctx, id, input.RevisionID, actor)
	if err != nil {
		return ActivationResult{}, err
	}
	if !result.Passed {
		return ActivationResult{}, &Error{Status: 409, Code: result.Code, Message: result.Message}
	}
	return store.ActivatePeer(ctx, write)
}

// activationReady checks scoring-side prerequisites shared by every peer activation.
func (s *Service) activationReady(ctx context.Context, events []string) error {
	mode, ok := s.Authorities.(PeerModeStore)
	if s.Authorities == nil || !ok {
		return registryUnavailable()
	}
	state, err := mode.PeerMode(ctx)
	if err != nil {
		return err
	}
	if !state.Enabled || state.NodeID == nil || *state.NodeID != s.SourceID {
		return &Error{Status: 409, Code: "PEER_MODE_REQUIRED", Message: "Adopt existing records and enable peer mode on this installation first"}
	}
	registry, err := s.Authorities.ReadAuthorities(ctx)
	if err != nil {
		return err
	}
	owned := map[string]bool{}
	for _, entry := range registry.Entries {
		if entry.Scope == domain.Planning {
			owned[entry.ScopeID] = true
		}
	}
	// Events present here must have an owner. An event not present yet arrives by snapshot or by its creation
	// group; receivers derive or verify its owner then and report a missing registry entry as needing attention.
	local := map[string]bool{}
	for _, event := range registry.Events {
		local[event.ID] = true
	}
	for _, event := range events {
		if !owned[event] && (event == domain.CatalogScopeID || local[event] || registry.Truncated) {
			return &Error{Status: 409, Code: "AUTHORITY_REQUIRED", Message: "Every selected event on this installation needs a planning owner in the authority registry"}
		}
	}
	return nil
}
