package peerconfig

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"github.com/jawimanagement/log-services/internal/application/integrations"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var idPattern = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}$`)
var tokenPattern = regexp.MustCompile(`^[0-7][0-9A-HJKMNP-TV-Z]{25}\.[A-Za-z0-9_-]{43}$`)

// Service configures inert drafts and identity checks; ownership activation remains a separate reviewed flow.
type Service struct {
	Store       Store
	Vault       Vault
	Probe       Probe
	Authorities Authorities
	SourceID    string
	Flags       RuntimeFlags
}

// Read returns saved configuration and the current executable flags without decrypting any credentials.
// ActivationReady covers installation-wide prerequisites; each peer activation rechecks its own.
func (s *Service) Read(ctx context.Context) (Configuration, error) {
	result, err := s.Store.ReadConfiguration(ctx)
	result.ConfiguredID = s.SourceID
	result.Runtime = s.Flags
	result.ActivationConcerns = s.activationConcerns(ctx, result.Peers)
	result.ActivationReady = len(result.ActivationConcerns) == 0
	return result, err
}

// activationConcerns lists installation-wide blockers that peer activation would reject.
func (s *Service) activationConcerns(ctx context.Context, peers []PeerView) []string {
	concerns := []string{}
	if s.Authorities == nil {
		return append(concerns, "The authority registry is unavailable; configure the source database and encryption key.")
	}
	registry, err := s.Authorities.ReadAuthorities(ctx)
	if err != nil || !registry.Installed {
		return append(concerns, "The authority registry needs scoring metadata version 5 before ownership can be provisioned.")
	}
	catalog := false
	for _, entry := range registry.Entries {
		catalog = catalog || (entry.ScopeID == domain.CatalogScopeID && entry.Scope == domain.Planning)
	}
	if !catalog {
		concerns = append(concerns, "Assign the shared catalog planning owner; only that node can create events and catalog records.")
	}
	if mode, ok := s.Authorities.(PeerModeStore); ok {
		if state, err := mode.PeerMode(ctx); err != nil {
			concerns = append(concerns, "Peer mode state could not be read.")
		} else if !state.Enabled {
			if state.UnboundTotal > 0 {
				concerns = append(concerns, "Adopt existing records ("+strconv.FormatInt(state.UnboundTotal, 10)+" not yet bound), then enable peer mode.")
			} else {
				concerns = append(concerns, "Enable peer mode on this installation.")
			}
		}
	}
	for _, peer := range peers {
		if !peer.Revoked && !slices.Contains(peer.EventIDs, domain.CatalogScopeID) {
			concerns = append(concerns, "Peer "+peer.Name+" does not include the shared catalog scope that event records depend on.")
		}
	}
	return concerns
}

// SaveLocal keeps the established installation identity and requires a current revision for changes.
func (s *Service) SaveLocal(ctx context.Context, input LocalSettings, actor string) (LocalView, error) {
	input.Name = strings.TrimSpace(input.Name)
	if err := (domain.Node{ID: s.SourceID, Name: input.Name, Capabilities: input.Capabilities}).Validate(); err != nil || len(input.Name) > 100 || !idPattern.MatchString(actor) {
		return LocalView{}, invalid("Configure a valid source identity, name and node capabilities")
	}
	return s.Store.SaveLocalNode(ctx, s.SourceID, input, actor)
}

// SavePeer persists a disabled draft and invalidates old verification whenever its connection or scopes change.
func (s *Service) SavePeer(ctx context.Context, input PeerSettings, actor string) (PeerView, error) {
	input.Name = strings.TrimSpace(input.Name)
	input.Endpoint = strings.TrimSuffix(strings.TrimSpace(input.Endpoint), "/")
	if input.ID == s.SourceID || len(input.Name) > 100 || !idPattern.MatchString(actor) || (domain.Node{ID: input.ID, Name: input.Name, Capabilities: input.Capabilities}).Validate() != nil {
		return PeerView{}, invalid("Use a different valid peer identity, name and capabilities")
	}
	endpoint, err := url.Parse(input.Endpoint)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawPath != "" || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" || endpoint.Opaque != "" || (endpoint.Scheme != "https" && (endpoint.Scheme != "http" || !s.Flags.AllowHTTP)) || len(input.Endpoint) > 2048 {
		return PeerView{}, invalid("Use a root HTTPS endpoint, or explicitly configured development/LAN HTTP")
	}
	if endpoint.Port() != "" {
		port, err := strconv.Atoi(endpoint.Port())
		if err != nil || port < 1 || port > 65535 {
			return PeerView{}, invalid("Use a valid peer port")
		}
	}
	if len(input.EventIDs) < 1 || len(input.EventIDs) > 128 || len(input.OriginNodeIDs) < 1 || len(input.OriginNodeIDs) > 256 {
		return PeerView{}, invalid("Select explicit complete events and original node identities")
	}
	for _, list := range [][]string{input.EventIDs, input.OriginNodeIDs} {
		seen := map[string]bool{}
		for _, id := range list {
			if !idPattern.MatchString(id) || seen[id] {
				return PeerView{}, invalid("Selections must contain unique valid identities")
			}
			seen[id] = true
		}
	}
	if input.BaseRevisionID != "" && !idPattern.MatchString(input.BaseRevisionID) {
		return PeerView{}, invalid("Invalid base revision")
	}
	write := DraftWrite{Settings: input, RevisionID: integrations.NewID(), ActorID: actor}
	if input.UseStoredToken {
		if input.Token != "" || input.BaseRevisionID == "" {
			return PeerView{}, invalid("Choose a saved or a replacement credential")
		}
		prior, err := s.Store.LoadPeerDraft(ctx, input.ID)
		if err != nil {
			return PeerView{}, err
		}
		if prior.View.RevisionID != input.BaseRevisionID {
			return PeerView{}, &Error{Status: 409, Code: "REVISION_CHANGED", Message: "Reload the changed peer configuration"}
		}
		write.CredentialID = prior.CredentialID
	} else if input.Token != "" {
		if !tokenPattern.MatchString(input.Token) {
			return PeerView{}, invalid("Use a recipient-issued peer credential")
		}
		secret, err := base64.RawURLEncoding.DecodeString(strings.Split(input.Token, ".")[1])
		valid := err == nil && len(secret) == 32 && base64.RawURLEncoding.EncodeToString(secret) == strings.Split(input.Token, ".")[1]
		clear(secret)
		if !valid {
			return PeerView{}, invalid("Invalid peer credential")
		}
		write.CredentialID = integrations.NewID()
		write.Ciphertext, err = s.Vault.EncryptPeerCredential(input.Token, write.CredentialID)
		if err != nil {
			return PeerView{}, err
		}
	}
	write.Settings.Token = ""
	return s.Store.SavePeerDraft(ctx, write)
}

// TestPeer checks a saved revision's recipient identity and stores a bounded, non-secret observation.
func (s *Service) TestPeer(ctx context.Context, id, revision, actor string) (ProbeResult, error) {
	if !idPattern.MatchString(id) || !idPattern.MatchString(revision) || !idPattern.MatchString(actor) {
		return ProbeResult{}, invalid("Invalid peer or revision")
	}
	draft, err := s.Store.LoadPeerDraft(ctx, id)
	if err != nil {
		return ProbeResult{}, err
	}
	if draft.View.RevisionID != revision {
		return ProbeResult{}, &Error{Status: 409, Code: "REVISION_CHANGED", Message: "Reload the changed peer configuration"}
	}
	result := ProbeResult{Code: "PEER_CREDENTIAL_REQUIRED", Message: "Save a credential issued by the recipient before testing"}
	if draft.CredentialID != "" {
		token, err := s.Vault.DecryptPeerCredential(draft.Ciphertext, draft.CredentialID)
		if err != nil {
			return result, &Error{Status: 503, Code: "CREDENTIAL_UNAVAILABLE", Message: "The saved credential cannot be opened with this service key"}
		}
		identity, err := s.Probe.ProbeIdentity(ctx, draft.View.Endpoint, token)
		result = ProbeResult{Code: "PEER_UNREACHABLE", Message: "Connection failed. Check the recipient listener, transport and credential."}
		if err == nil {
			result = ProbeResult{Code: "PEER_IDENTITY_MISMATCH", Message: "The endpoint belongs to another node or protocol"}
			if identity.Node.ID == id && identity.ProtocolVersion == domain.ProtocolVersion {
				result = s.compareRegistry(ctx, identity.AuthorityFingerprint)
			}
		}
	}
	return result, s.Store.RecordPeerProbe(ctx, id, revision, result, actor)
}

// compareRegistry passes a verified identity only when both registries match or both are unavailable.
// A later registry change is rechecked by activation; this stored result is a point-in-time observation.
func (s *Service) compareRegistry(ctx context.Context, remote string) ProbeResult {
	local, err := s.localFingerprint(ctx)
	if err != nil {
		return ProbeResult{Code: "AUTHORITY_REGISTRY_UNAVAILABLE", Message: "Recipient identity verified, but the local authority registry could not be read"}
	}
	if local != remote {
		return ProbeResult{Code: "AUTHORITY_REGISTRY_MISMATCH", Message: "Recipient identity verified, but its configured authority registry differs. Assign the same owners on both installations."}
	}
	return ProbeResult{Passed: true, Code: "IDENTITY_VERIFIED", Message: "Recipient identity and authority registry verified. Event permissions and activation are checked separately."}
}

// IssueCredential returns fresh bearer material once; persistence receives only a hash and an explicit expiry.
func (s *Service) IssueCredential(ctx context.Context, id, actor string) (Credential, error) {
	if !idPattern.MatchString(id) || !idPattern.MatchString(actor) {
		return Credential{}, invalid("Invalid peer identity")
	}
	if _, err := s.Store.LoadPeerDraft(ctx, id); err != nil {
		return Credential{}, err
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return Credential{}, err
	}
	defer clear(secret)
	result := Credential{ID: integrations.NewID(), ExpiresAt: time.Now().UTC().Add(90 * 24 * time.Hour)}
	result.Token = result.ID + "." + base64.RawURLEncoding.EncodeToString(secret)
	hash := sha256.Sum256(secret)
	if err := s.Store.IssuePeerCredential(ctx, id, result, hash[:], actor); err != nil {
		return Credential{}, err
	}
	return result, nil
}

// PausePeer stops traffic through this connection while retaining accepted groups and frozen obligations.
func (s *Service) PausePeer(ctx context.Context, id, actor string) error {
	if !idPattern.MatchString(id) || !idPattern.MatchString(actor) {
		return invalid("Invalid peer identity")
	}
	return s.Store.PausePeer(ctx, id, actor)
}

// RetryForward starts a fresh attempt cycle for the same authorized frozen destination; it never reroutes a group.
func (s *Service) RetryForward(ctx context.Context, id, actor string) error {
	if !idPattern.MatchString(id) || !idPattern.MatchString(actor) {
		return invalid("Invalid delivery identity")
	}
	return s.Store.RetryForward(ctx, id, actor)
}

// invalid reports a concise validation error without echoing submitted credentials.
func invalid(message string) error { return &Error{400, "VALIDATION_FAILED", message} }
