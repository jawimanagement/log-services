// Package peersync defines the proposed arena synchronization protocol without transport or storage dependencies.
package peersync

import (
	"errors"
	"strings"
)

// Capability is a combinable installation responsibility, not a separate process identity.
type Capability string

const (
	Arena       Capability = "arena"
	Centralized Capability = "centralized"
	Cloud       Capability = "cloud"
)

// Node retains its identity across process restarts and may serve multiple roles.
type Node struct {
	ID           string       `json:"id"`
	Name         string       `json:"name"`
	Capabilities []Capability `json:"capabilities"`
}

// Validate rejects missing identities, unknown capabilities and ambiguous duplicate roles.
func (n Node) Validate() error {
	if !validID(n.ID) || strings.TrimSpace(n.Name) == "" || len(n.Capabilities) == 0 {
		return errors.New("invalid node identity or capabilities")
	}
	seen := map[Capability]bool{}
	for _, c := range n.Capabilities {
		if (c != Arena && c != Centralized && c != Cloud) || seen[c] {
			return errors.New("invalid or duplicate capability")
		}
		seen[c] = true
	}
	return nil
}

// validID accepts canonical uppercase ULIDs without assigning clock-order semantics to them.
func validID(id string) bool {
	if len(id) != 26 || id[0] > '7' {
		return false
	}
	for _, c := range id {
		if !strings.ContainsRune("0123456789ABCDEFGHJKMNPQRSTVWXYZ", c) {
			return false
		}
	}
	return true
}

// Scope authorizes one event and either all its arenas or an explicit nonempty arena set.
// Arena zero represents event-wide planning; it requires AllArenas permission.
type Scope struct {
	EventID   string `json:"event_id"`
	AllArenas bool   `json:"all_arenas"`
	Arenas    []int  `json:"arenas"`
}

// Validate rejects implicit wildcards and contradictory arena restrictions.
func (s Scope) Validate() error {
	if !validID(s.EventID) || (s.AllArenas && len(s.Arenas) != 0) || (!s.AllArenas && len(s.Arenas) == 0) {
		return errors.New("invalid event/arena scope")
	}
	seen := map[int]bool{}
	for _, arena := range s.Arenas {
		if arena < 1 || seen[arena] {
			return errors.New("invalid or duplicate arena")
		}
		seen[arena] = true
	}
	return nil
}

// Allows evaluates a valid scope without treating absent arenas as a wildcard.
func (s Scope) Allows(eventID string, arena int) bool {
	if s.Validate() != nil || eventID != s.EventID || arena < 0 {
		return false
	}
	if s.AllArenas {
		return true
	}
	for _, allowed := range s.Arenas {
		if arena == allowed {
			return true
		}
	}
	return false
}

// Peer references protected credentials; it never contains plaintext authentication material.
type Peer struct {
	NodeID        string
	Endpoint      string
	CredentialRef string
	Enabled       bool
}

// RouteRevision freezes routing membership; current authorization must still be checked at send time.
type RouteRevision struct {
	ID         string
	PeerNodeID string
	Scopes     []Scope
}
