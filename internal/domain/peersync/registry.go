package peersync

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
	"strconv"
	"strings"
)

// CatalogScopeID is the reserved stream identity for shared catalog rows. It is a valid canonical ULID
// that random event identities cannot produce in practice, and it is never an events row.
const CatalogScopeID = "00000000000000000000000000"

// catalogEntities have no event column and are shared across events under one designated planning owner.
var catalogEntities = map[string]bool{"athletes": true, "category": true, "age_group": true, "weight_class": true, "weight": true}

// IsCatalogEntity reports whether new rows of this kind bind to the reserved shared-catalog scope.
func IsCatalogEntity(kind string) bool { return catalogEntities[kind] }

// AuthorityOrigin separates operator assignments from rows deterministically derived during event creation.
type AuthorityOrigin string

const (
	// ConfiguredAuthority is entered by an operator and must be identical on every installation.
	ConfiguredAuthority AuthorityOrigin = "configured"
	// DerivedAuthority is created when the catalog owner creates an event; every receiver derives it equally.
	DerivedAuthority AuthorityOrigin = "derived"
)

// Authority assigns one scope's owner for new records. Arena zero is planning; execution needs an arena.
// It authorizes provisioning only; existing record ownership changes require a fenced transfer.
type Authority struct {
	ScopeID     string          `json:"scope_id"`
	Scope       OwnershipScope  `json:"ownership_scope"`
	Arena       int             `json:"arena"`
	OwnerNodeID string          `json:"owner_node_id"`
	Epoch       uint64          `json:"authority_epoch"`
	Origin      AuthorityOrigin `json:"origin"`
}

// Validate rejects ambiguous arenas, catalog execution rows and identities outside the protocol alphabet.
func (a Authority) Validate() error {
	if !validID(a.ScopeID) || !validID(a.OwnerNodeID) || a.Epoch == 0 || a.Epoch > MaxVersion || a.Arena < 0 {
		return errors.New("invalid authority identity or epoch")
	}
	if (a.Scope == Planning) != (a.Arena == 0) || (a.Scope != Planning && a.Scope != Execution) {
		return errors.New("planning authority is event-wide and execution authority needs an arena")
	}
	if a.ScopeID == CatalogScopeID && a.Scope != Planning {
		return errors.New("shared catalogs have planning authority only")
	}
	if a.Origin != ConfiguredAuthority && a.Origin != DerivedAuthority {
		return errors.New("invalid authority origin")
	}
	return nil
}

// AuthorityFingerprint hashes configured assignments in canonical order so installations can compare
// registries. Derived event rows are excluded because they appear as event creations propagate.
func AuthorityFingerprint(entries []Authority) string {
	lines := []string{}
	for _, entry := range entries {
		if entry.Origin != ConfiguredAuthority {
			continue
		}
		lines = append(lines, strings.Join([]string{entry.ScopeID, string(entry.Scope), strconv.Itoa(entry.Arena), entry.OwnerNodeID, strconv.FormatUint(entry.Epoch, 10)}, "|"))
	}
	sort.Strings(lines)
	sum := sha256.Sum256([]byte("authority-registry:v1\n" + strings.Join(lines, "\n")))
	return hex.EncodeToString(sum[:])
}
