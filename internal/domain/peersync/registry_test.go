package peersync

import "testing"

// TestAuthorityValidation keeps planning event-wide, execution arena-specific and catalogs planning-only.
func TestAuthorityValidation(t *testing.T) {
	owner := "01M80TQZZWD6H6T8Q3KF7XHY32"
	event := "01M80TQZZWD6H6T8Q3KF7XHY33"
	valid := []Authority{
		{ScopeID: CatalogScopeID, Scope: Planning, OwnerNodeID: owner, Epoch: 1, Origin: ConfiguredAuthority},
		{ScopeID: event, Scope: Planning, OwnerNodeID: owner, Epoch: 1, Origin: DerivedAuthority},
		{ScopeID: event, Scope: Execution, Arena: 2, OwnerNodeID: owner, Epoch: 3, Origin: ConfiguredAuthority},
	}
	for _, entry := range valid {
		if err := entry.Validate(); err != nil {
			t.Fatalf("valid authority rejected: %+v", entry)
		}
	}
	invalid := []Authority{
		{ScopeID: event, Scope: Planning, Arena: 1, OwnerNodeID: owner, Epoch: 1, Origin: ConfiguredAuthority},
		{ScopeID: event, Scope: Execution, OwnerNodeID: owner, Epoch: 1, Origin: ConfiguredAuthority},
		{ScopeID: CatalogScopeID, Scope: Execution, Arena: 1, OwnerNodeID: owner, Epoch: 1, Origin: ConfiguredAuthority},
		{ScopeID: event, Scope: Planning, OwnerNodeID: owner, Epoch: 0, Origin: ConfiguredAuthority},
		{ScopeID: event, Scope: Planning, OwnerNodeID: owner, Epoch: MaxVersion + 1, Origin: ConfiguredAuthority},
		{ScopeID: event, Scope: Planning, OwnerNodeID: "bad", Epoch: 1, Origin: ConfiguredAuthority},
		{ScopeID: event, Scope: Planning, OwnerNodeID: owner, Epoch: 1, Origin: "guessed"},
	}
	for _, entry := range invalid {
		if entry.Validate() == nil {
			t.Fatalf("invalid authority accepted: %+v", entry)
		}
	}
	if !validID(CatalogScopeID) || !IsCatalogEntity("weight") || IsCatalogEntity("participant") {
		t.Fatal("catalog scope classification changed")
	}
}

// TestAuthorityFingerprintIsCanonical ignores order and derived rows but detects owner/epoch differences.
func TestAuthorityFingerprintIsCanonical(t *testing.T) {
	owner := "01M80TQZZWD6H6T8Q3KF7XHY32"
	other := "01M80TQZZWD6H6T8Q3KF7XHY34"
	event := "01M80TQZZWD6H6T8Q3KF7XHY33"
	catalog := Authority{ScopeID: CatalogScopeID, Scope: Planning, OwnerNodeID: owner, Epoch: 1, Origin: ConfiguredAuthority}
	planning := Authority{ScopeID: event, Scope: Planning, OwnerNodeID: owner, Epoch: 1, Origin: ConfiguredAuthority}
	derived := Authority{ScopeID: other, Scope: Planning, OwnerNodeID: owner, Epoch: 1, Origin: DerivedAuthority}
	base := AuthorityFingerprint([]Authority{catalog, planning})
	if base != AuthorityFingerprint([]Authority{planning, derived, catalog}) {
		t.Fatal("fingerprint depends on order or derived rows")
	}
	changed := planning
	changed.OwnerNodeID = other
	if base == AuthorityFingerprint([]Authority{catalog, changed}) {
		t.Fatal("owner change kept the fingerprint")
	}
	changed = planning
	changed.Epoch = 2
	if base == AuthorityFingerprint([]Authority{catalog, changed}) {
		t.Fatal("epoch change kept the fingerprint")
	}
	if len(AuthorityFingerprint(nil)) != 64 || AuthorityFingerprint(nil) == base {
		t.Fatal("empty registry must have its own fingerprint")
	}
}
