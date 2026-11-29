package peersync

import "errors"

var (
	ErrAuthority    = errors.New("change does not match current ownership or authority epoch")
	ErrStaleVersion = errors.New("change does not follow the current ownership-scope version")
	ErrTombstone    = errors.New("deleted record requires explicit coordinated restoration")
)

// Authorize checks one current ownership fence; adapters must lock it with the effects transaction.
// It complements Group.Validate and does not authenticate transport identities or grant transfers.
func (o Ownership) Authorize(eventID, origin string, c Change) error {
	if o.EventID != eventID || o.Entity != c.Entity || o.Scope != c.Scope || o.Arena != c.Arena || o.OwnerNodeID != origin || c.Version.OwnerNodeID != origin || o.Epoch != c.Version.Epoch {
		return ErrAuthority
	}
	if o.Version != c.Version.Expected || c.Version.Result != c.Version.Expected+1 || c.Version.Result > MaxVersion {
		return ErrStaleVersion
	}
	if o.Deleted {
		return ErrTombstone
	}
	if c.Operation == Delete && c.Entity.Kind == "match_schedule" {
		return errors.New("mixed-ownership deletion requires an explicit handler")
	}
	for field := range c.Fields {
		scope, ok := FieldScope(c.Entity.Kind, field, c.Scope)
		if !ok || scope != c.Scope {
			return ErrAuthority
		}
	}
	return nil
}
