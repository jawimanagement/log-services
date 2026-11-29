package peerconfig

import (
	"context"
	"errors"
	"testing"

	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
)

const (
	testLocal = "01M80TQZZWD6H6T8Q3KF7XHY30"
	testPeer  = "01M80TQZZWD6H6T8Q3KF7XHY31"
	testRev   = "01M80TQZZWD6H6T8Q3KF7XHY32"
	testActor = "01M80TQZZWD6H6T8Q3KF7XHY33"
	testEvent = "01M80TQZZWD6H6T8Q3KF7XHY34"
)

// fakeStore implements only the configuration methods these use cases call.
type fakeStore struct {
	Store
	peers    []PeerView
	recorded ProbeResult
}

func (f *fakeStore) ReadConfiguration(context.Context) (Configuration, error) {
	return Configuration{Peers: f.peers}, nil
}
func (f *fakeStore) LoadPeerDraft(context.Context, string) (StoredDraft, error) {
	return StoredDraft{View: PeerView{ID: testPeer, RevisionID: testRev, Endpoint: "https://peer"}, CredentialID: testRev, Ciphertext: []byte{1}}, nil
}
func (f *fakeStore) RecordPeerProbe(_ context.Context, _, _ string, result ProbeResult, _ string) error {
	f.recorded = result
	return nil
}

type fakeVault struct{ Vault }

func (fakeVault) DecryptPeerCredential([]byte, string) (string, error) { return "token", nil }

type fakeProbe struct{ fingerprint string }

func (p fakeProbe) ProbeIdentity(context.Context, string, string) (Identity, error) {
	return Identity{Node: domain.Node{ID: testPeer, Name: "peer", Capabilities: []domain.Capability{domain.Centralized}}, ProtocolVersion: domain.ProtocolVersion, AuthorityFingerprint: p.fingerprint}, nil
}

type fakeAuthorities struct {
	fingerprint string
	assigned    []domain.Authority
}

func (f *fakeAuthorities) ReadAuthorities(context.Context) (AuthorityRegistryView, error) {
	return AuthorityRegistryView{Installed: true, Fingerprint: f.fingerprint}, nil
}
func (f *fakeAuthorities) AuthorityFingerprint(context.Context) (string, error) {
	return f.fingerprint, nil
}
func (f *fakeAuthorities) AssignPlanningAuthority(_ context.Context, entry domain.Authority, _ string) error {
	f.assigned = append(f.assigned, entry)
	return nil
}

// TestPeerProbeComparesAuthorityRegistries passes identity only when configured registries agree.
func TestPeerProbeComparesAuthorityRegistries(t *testing.T) {
	match := domain.AuthorityFingerprint(nil)
	cases := []struct {
		name          string
		local, remote string
		authorities   bool
		passed        bool
		code          string
	}{
		{"both unavailable", "", "", false, true, "IDENTITY_VERIFIED"},
		{"matching", match, match, true, true, "IDENTITY_VERIFIED"},
		{"different", match, "0000000000000000000000000000000000000000000000000000000000000000", true, false, "AUTHORITY_REGISTRY_MISMATCH"},
		{"remote unavailable", match, "", true, false, "AUTHORITY_REGISTRY_MISMATCH"},
	}
	for _, c := range cases {
		store := &fakeStore{}
		service := &Service{Store: store, Vault: fakeVault{}, Probe: fakeProbe{c.remote}, SourceID: testLocal}
		if c.authorities {
			service.Authorities = &fakeAuthorities{fingerprint: c.local}
		}
		result, err := service.TestPeer(context.Background(), testPeer, testRev, testActor)
		if err != nil || result.Passed != c.passed || result.Code != c.code || store.recorded != result {
			t.Fatalf("%s: %+v %v", c.name, result, err)
		}
	}
}

// TestAssignAuthorityValidatesOwnerAndScope rejects unknown owners and only assigns first planning owners.
func TestAssignAuthorityValidatesOwnerAndScope(t *testing.T) {
	registry := &fakeAuthorities{}
	const relayed = "01M80TQZZWD6H6T8Q3KF7XHY35"
	store := &fakeStore{peers: []PeerView{{ID: testPeer, OriginNodeIDs: []string{relayed}}, {ID: testRev, Revoked: true, OriginNodeIDs: []string{testActor}}}}
	service := &Service{Store: store, Authorities: registry, SourceID: testLocal}
	ctx := context.Background()
	for _, owner := range []string{testLocal, testPeer, relayed} {
		if _, err := service.AssignAuthority(ctx, AuthorityAssignment{ScopeID: testEvent, OwnerNodeID: owner}, testActor); err != nil {
			t.Fatal(err)
		}
	}
	var known *Error
	for _, input := range []AuthorityAssignment{
		{ScopeID: testEvent, OwnerNodeID: testRev},
		{ScopeID: testEvent, OwnerNodeID: testActor},
		{ScopeID: "bad", OwnerNodeID: testLocal},
	} {
		if _, err := service.AssignAuthority(ctx, input, testActor); !errors.As(err, &known) || known.Status != 400 {
			t.Fatalf("invalid assignment accepted: %+v %v", input, err)
		}
	}
	if len(registry.assigned) != 3 || registry.assigned[0].Epoch != 1 || registry.assigned[0].Scope != domain.Planning || registry.assigned[0].Origin != domain.ConfiguredAuthority {
		t.Fatalf("unexpected assignments: %+v", registry.assigned)
	}
	if _, err := (&Service{Store: store, SourceID: testLocal}).ReadAuthorities(ctx); !errors.As(err, &known) || known.Code != "AUTHORITY_REGISTRY_UNAVAILABLE" {
		t.Fatal("missing registry did not report unavailability")
	}
}
