package secrets

import (
	"bytes"
	"encoding/base64"
	"testing"
)

// TestCredentialEnvelope verifies nonces, revision binding, tamper detection and key separation.
func TestCredentialEnvelope(t *testing.T) {
	vault, err := New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	a, _ := vault.Encrypt("database-password", "revision-a")
	b, _ := vault.Encrypt("database-password", "revision-a")
	if bytes.Equal(a, b) || bytes.Contains(a, []byte("database-password")) {
		t.Fatal("credential encryption did not use independent nonces")
	}
	plain, err := vault.Decrypt(a, "revision-a")
	if err != nil || plain != "database-password" {
		t.Fatal("password round trip failed")
	}
	if _, err := vault.Decrypt(a, "revision-b"); err == nil {
		t.Fatal("ciphertext moved to another revision")
	}
	a[len(a)-1] ^= 1
	if _, err := vault.Decrypt(a, "revision-a"); err == nil {
		t.Fatal("tampering accepted")
	}
	other, _ := New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{8}, 32)))
	if _, err := other.Decrypt(b, "revision-a"); err == nil {
		t.Fatal("wrong key accepted")
	}
	if vault.Fingerprint([]byte("a")) == vault.Fingerprint([]byte("b")) {
		t.Fatal("changed settings retained proof")
	}
}

// TestPeerCredentialPurpose rejects password/peer-envelope substitution and cross-revision token reuse.
func TestPeerCredentialPurpose(t *testing.T) {
	vault, _ := New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	peer, _ := vault.EncryptPeerCredential("fixture-token", "revision-a")
	password, _ := vault.Encrypt("fixture-password", "revision-a")
	if plain, err := vault.DecryptPeerCredential(peer, "revision-a"); err != nil || plain != "fixture-token" {
		t.Fatal("peer credential round trip failed")
	}
	if _, err := vault.DecryptPeerCredential(password, "revision-a"); err == nil {
		t.Fatal("database password became a peer token")
	}
	if _, err := vault.Decrypt(peer, "revision-a"); err == nil {
		t.Fatal("peer token became a database password")
	}
	if _, err := vault.DecryptPeerCredential(peer, "revision-b"); err == nil {
		t.Fatal("peer token moved between revisions")
	}
}
