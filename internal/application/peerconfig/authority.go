package peerconfig

import (
	"context"
	"slices"
	"time"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

// AuthorityView is one registry row. Assigned-by identities stay in scoring storage for provenance.
type AuthorityView struct {
	ScopeID     string                 `json:"scope_id"`
	Scope       domain.OwnershipScope  `json:"ownership_scope"`
	Arena       int                    `json:"arena"`
	OwnerNodeID string                 `json:"owner_node_id"`
	Epoch       uint64                 `json:"authority_epoch"`
	Origin      domain.AuthorityOrigin `json:"origin"`
	AssignedAt  time.Time              `json:"assigned_at"`
}

// AuthorityEvent lists a local event with its current planning owner so operators can assign missing ones.
type AuthorityEvent struct {
	ID                  string  `json:"id"`
	Name                string  `json:"name"`
	Arenas              *int    `json:"arenas"`
	PlanningOwnerNodeID *string `json:"planning_owner_node_id"`
}

// AuthorityRegistryView is a bounded read model; Installed is false until scoring metadata v5 exists.
type AuthorityRegistryView struct {
	Installed      bool             `json:"installed"`
	CatalogScopeID string           `json:"catalog_scope_id"`
	Fingerprint    string           `json:"fingerprint"`
	Entries        []AuthorityView  `json:"entries"`
	Events         []AuthorityEvent `json:"events"`
	Truncated      bool             `json:"truncated"`
}

// AuthorityAssignment names a planning scope (event or shared catalog) and its first owner.
type AuthorityAssignment struct {
	ScopeID     string `json:"scope_id"`
	OwnerNodeID string `json:"owner_node_id"`
}

// Authorities is the scoring-side registry port. Assignments are create-only at epoch 1; changing an
// existing owner is a fenced transfer and deliberately absent from this port.
type Authorities interface {
	ReadAuthorities(context.Context) (AuthorityRegistryView, error)
	AuthorityFingerprint(context.Context) (string, error)
	AssignPlanningAuthority(context.Context, domain.Authority, string) error
}

// ReadAuthorities returns the registry and fingerprint without exposing who assigned each row.
func (s *Service) ReadAuthorities(ctx context.Context) (AuthorityRegistryView, error) {
	if s.Authorities == nil {
		return AuthorityRegistryView{}, registryUnavailable()
	}
	return s.Authorities.ReadAuthorities(ctx)
}

// AssignAuthority records the first planning owner of an event or of the shared catalog. The owner must be
// this installation or a configured, unrevoked peer, so a typo cannot hand authority to an unknown node.
func (s *Service) AssignAuthority(ctx context.Context, input AuthorityAssignment, actor string) (AuthorityRegistryView, error) {
	if s.Authorities == nil {
		return AuthorityRegistryView{}, registryUnavailable()
	}
	entry := domain.Authority{ScopeID: input.ScopeID, Scope: domain.Planning, OwnerNodeID: input.OwnerNodeID, Epoch: 1, Origin: domain.ConfiguredAuthority}
	if !idPattern.MatchString(actor) || !idPattern.MatchString(input.ScopeID) || !idPattern.MatchString(input.OwnerNodeID) || entry.Validate() != nil {
		return AuthorityRegistryView{}, invalid("Select a valid event or shared catalog and owner node")
	}
	if err := s.knownNode(ctx, input.OwnerNodeID); err != nil {
		return AuthorityRegistryView{}, err
	}
	if err := s.Authorities.AssignPlanningAuthority(ctx, entry, actor); err != nil {
		return AuthorityRegistryView{}, err
	}
	return s.Authorities.ReadAuthorities(ctx)
}

// localFingerprint reports an empty value when this process has no registry, matching the probe contract.
func (s *Service) localFingerprint(ctx context.Context) (string, error) {
	if s.Authorities == nil {
		return "", nil
	}
	return s.Authorities.AuthorityFingerprint(ctx)
}

// registryUnavailable keeps the management response stable when scoring metadata cannot be reached.
func registryUnavailable() error {
	return &Error{Status: 503, Code: "AUTHORITY_REGISTRY_UNAVAILABLE", Message: "The authority registry requires reachable scoring metadata version 5"}
}

// UnboundRecords counts existing business rows of one kind that have no ownership binding yet.
type UnboundRecords struct {
	Kind  string `json:"kind"`
	Count int64  `json:"count"`
}

// PeerModeView reports whether this scoring database enforces ownership guards and what blocks enabling.
type PeerModeView struct {
	Installed    bool             `json:"installed"`
	Enabled      bool             `json:"enabled"`
	NodeID       *string          `json:"node_id"`
	EnabledAt    *time.Time       `json:"enabled_at"`
	Unbound      []UnboundRecords `json:"unbound"`
	UnboundTotal int64            `json:"unbound_total"`
}

// AdoptionResult reports how many existing rows a confirmed adoption bound.
type AdoptionResult struct {
	ScopeID string `json:"scope_id"`
	Bound   int64  `json:"bound"`
}

// PeerModeStore is the scoring-side activation port. Enabling never disables or rewrites existing ownership.
type PeerModeStore interface {
	PeerMode(context.Context) (PeerModeView, error)
	AdoptScope(context.Context, string, string) (int64, error)
	EnablePeerMode(context.Context, string, string) error
}

// ReadPeerMode returns guard state and unbound counts without exposing row contents.
func (s *Service) ReadPeerMode(ctx context.Context) (PeerModeView, error) {
	mode, ok := s.Authorities.(PeerModeStore)
	if s.Authorities == nil || !ok {
		return PeerModeView{}, registryUnavailable()
	}
	return mode.PeerMode(ctx)
}

// AdoptScope binds existing rows of a scope that already has a planning owner. Installations that adopt the
// same baseline data derive identical bindings; differing data later surfaces as conflicts or waits.
func (s *Service) AdoptScope(ctx context.Context, scope, actor string) (AdoptionResult, error) {
	mode, ok := s.Authorities.(PeerModeStore)
	if s.Authorities == nil || !ok {
		return AdoptionResult{}, registryUnavailable()
	}
	if !idPattern.MatchString(scope) || !idPattern.MatchString(actor) || !idPattern.MatchString(s.SourceID) {
		return AdoptionResult{}, invalid("Select a valid scope; the installation needs a stable source identity")
	}
	bound, err := mode.AdoptScope(ctx, scope, s.SourceID)
	return AdoptionResult{ScopeID: scope, Bound: bound}, err
}

// EnablePeerMode turns on ownership guards for this scoring database once every record is bound.
func (s *Service) EnablePeerMode(ctx context.Context, actor string) (PeerModeView, error) {
	mode, ok := s.Authorities.(PeerModeStore)
	if s.Authorities == nil || !ok {
		return PeerModeView{}, registryUnavailable()
	}
	if !idPattern.MatchString(actor) || !idPattern.MatchString(s.SourceID) {
		return PeerModeView{}, invalid("The installation needs a stable source identity before enabling peer mode")
	}
	if err := mode.EnablePeerMode(ctx, s.SourceID, actor); err != nil {
		return PeerModeView{}, err
	}
	return mode.PeerMode(ctx)
}

// ExecutionTransfer delegates one event arena's execution. ExpectedEpoch is the current authority epoch;
// FenceSequence is the old owner's stream position recorded when it transferred first (nil on that node).
type ExecutionTransfer struct {
	EventID       string  `json:"event_id"`
	Arena         int     `json:"arena"`
	OwnerNodeID   string  `json:"owner_node_id"`
	ExpectedEpoch uint64  `json:"expected_epoch"`
	FenceSequence *uint64 `json:"fence_sequence"`
}

// TransferResult reports the new authority and the fence other installations must reach before transferring.
type TransferResult struct {
	EventID       string `json:"event_id"`
	Arena         int    `json:"arena"`
	PreviousOwner string `json:"previous_owner_node_id"`
	OwnerNodeID   string `json:"owner_node_id"`
	Epoch         uint64 `json:"authority_epoch"`
	FenceSequence uint64 `json:"fence_sequence"`
	Moved         int64  `json:"records_moved"`
}

// TransferStore moves execution ownership under the scoring write lock after verifying the fence.
type TransferStore interface {
	TransferExecution(context.Context, ExecutionTransfer, string, string) (TransferResult, error)
}

// TransferExecution delegates an arena to another node (or back) with a fenced epoch increment.
// Run it on the current owner first, then on every other installation with the reported fence sequence.
func (s *Service) TransferExecution(ctx context.Context, input ExecutionTransfer, actor string) (TransferResult, error) {
	store, ok := s.Authorities.(TransferStore)
	if s.Authorities == nil || !ok {
		return TransferResult{}, registryUnavailable()
	}
	if !idPattern.MatchString(actor) || !idPattern.MatchString(input.EventID) || input.EventID == domain.CatalogScopeID || !idPattern.MatchString(input.OwnerNodeID) ||
		input.Arena < 1 || input.Arena > 1000 || input.ExpectedEpoch < 1 || input.ExpectedEpoch >= domain.MaxVersion || !idPattern.MatchString(s.SourceID) ||
		(input.FenceSequence != nil && (*input.FenceSequence > domain.MaxVersion)) {
		return TransferResult{}, invalid("Select a valid event, arena, owner and current epoch")
	}
	if err := s.knownNode(ctx, input.OwnerNodeID); err != nil {
		return TransferResult{}, err
	}
	return store.TransferExecution(ctx, input, s.SourceID, actor)
}

// knownNode accepts this installation, a configured unrevoked peer, or a node such a peer is permitted to relay.
// Centralized servers without a direct route (C1/C2 via the cloud) learn each other only as permitted origins.
func (s *Service) knownNode(ctx context.Context, id string) error {
	if id == s.SourceID {
		return nil
	}
	configuration, err := s.Store.ReadConfiguration(ctx)
	if err != nil {
		return err
	}
	for _, peer := range configuration.Peers {
		if !peer.Revoked && (peer.ID == id || slices.Contains(peer.OriginNodeIDs, id)) {
			return nil
		}
	}
	return invalid("The owner must be this installation, a configured peer or a node a peer may relay")
}
