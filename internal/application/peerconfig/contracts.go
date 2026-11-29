// Package peerconfig owns operator configuration without enabling scoring authority through configuration arrival.
package peerconfig

import (
	"context"
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"time"
)

// LocalSettings binds editable labels/capabilities to the installation's immutable configured source identity.
type LocalSettings struct {
	Name           string              `json:"name"`
	Capabilities   []domain.Capability `json:"capabilities"`
	BaseRevisionID string              `json:"base_revision_id"`
}

// PeerSettings contains a draft connection; bearer material is write-only and excluded from read models/audits.
type PeerSettings struct {
	ID             string              `json:"id"`
	Name           string              `json:"name"`
	Capabilities   []domain.Capability `json:"capabilities"`
	Endpoint       string              `json:"endpoint"`
	EventIDs       []string            `json:"event_ids"`
	OriginNodeIDs  []string            `json:"origin_node_ids"`
	Token          string              `json:"token"`
	UseStoredToken bool                `json:"use_stored_token"`
	BaseRevisionID string              `json:"base_revision_id"`
}

// PeerView returns only the current draft and safe connection observations.
type PeerView struct {
	ID               string              `json:"id"`
	Name             string              `json:"name"`
	Capabilities     []domain.Capability `json:"capabilities"`
	Endpoint         string              `json:"endpoint"`
	RevisionID       string              `json:"revision_id"`
	EventIDs         []string            `json:"event_ids"`
	OriginNodeIDs    []string            `json:"origin_node_ids"`
	Enabled          bool                `json:"enabled"`
	Revoked          bool                `json:"revoked"`
	HasOutboundToken bool                `json:"has_outbound_token"`
	HasInboundToken  bool                `json:"has_inbound_token"`
	TestedAt         *time.Time          `json:"tested_at"`
	TestCode         *string             `json:"test_code"`
}

// LocalView exposes metadata separately from immutable startup role flags.
type LocalView struct {
	ID           string              `json:"id"`
	Name         string              `json:"name"`
	Capabilities []domain.Capability `json:"capabilities"`
	RevisionID   string              `json:"revision_id"`
}

// RuntimeFlags describe running capabilities; saving metadata does not restart or reconfigure the process.
type RuntimeFlags struct {
	Listener  bool `json:"listener"`
	Apply     bool `json:"apply"`
	Forward   bool `json:"forward"`
	Cloud     bool `json:"cloud"`
	Pull      bool `json:"pull"`
	Snapshots bool `json:"snapshots"`
	AllowHTTP bool `json:"allow_http"`
}

// Configuration is a bounded management read model and an explicit distributed-activation gate.
type Configuration struct {
	ConfiguredID       string       `json:"configured_id"`
	Local              *LocalView   `json:"local"`
	Peers              []PeerView   `json:"peers"`
	Runtime            RuntimeFlags `json:"runtime"`
	ActivationReady    bool         `json:"activation_ready"`
	ActivationConcerns []string     `json:"activation_concerns"`
}

// Identity is the minimal authenticated probe reply; it contains no event or credential data.
// AuthorityFingerprint is empty when the responder has no reachable registry; it reveals no assignments.
type Identity struct {
	Node                 domain.Node `json:"node"`
	ProtocolVersion      int         `json:"protocol_version"`
	AuthorityFingerprint string      `json:"authority_fingerprint"`
}

// Credential is shown once during an explicit issue operation and is never part of cached configuration reads.
type Credential struct {
	ID        string    `json:"id"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// ProbeResult records identity verification rather than promising event permissions or ownership readiness.
type ProbeResult struct {
	Passed  bool   `json:"passed"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// StoredDraft carries protected credential references only within the service process.
type StoredDraft struct {
	View         PeerView
	CredentialID string
	Ciphertext   []byte
}

// DraftWrite is validated before reaching storage; only encrypted bearer material crosses this port.
type DraftWrite struct {
	Settings                 PeerSettings
	RevisionID, CredentialID string
	Ciphertext               []byte
	ActorID                  string
}

// Store selects the management methods independently of replication delivery repositories.
type Store interface {
	RecoveryStore
	ReadConfiguration(context.Context) (Configuration, error)
	SaveLocalNode(context.Context, string, LocalSettings, string) (LocalView, error)
	SavePeerDraft(context.Context, DraftWrite) (PeerView, error)
	LoadPeerDraft(context.Context, string) (StoredDraft, error)
	RecordPeerProbe(context.Context, string, string, ProbeResult, string) error
	IssuePeerCredential(context.Context, string, Credential, []byte, string) error
	PausePeer(context.Context, string, string) error
	RetryForward(context.Context, string, string) error
}

// Vault uses purpose-separated encryption for outbound tokens; incoming credentials retain only a hash.
type Vault interface {
	EncryptPeerCredential(string, string) ([]byte, error)
	DecryptPeerCredential([]byte, string) (string, error)
}

// Probe verifies one fixed identity route using the bounded peer transport.
type Probe interface {
	ProbeIdentity(context.Context, string, string) (Identity, error)
}

// Error exposes only stable operator diagnostics at management boundaries.
type Error struct {
	Status        int
	Code, Message string
}

// Error implements error without returning private transport or database details.
func (e *Error) Error() string { return e.Message }
