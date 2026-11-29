// Package secrets encrypts revision passwords using a separately provisioned environment key.
package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
)

// Vault keeps authenticated encryption and keyed verification proofs separate by purpose.
type Vault struct {
	aead           cipher.AEAD
	fingerprintKey []byte
}

// New requires an explicit 32-byte base64 key; it must remain stable across restarts and backups.
func New(encoded string) (*Vault, error) {
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) != 32 {
		return nil, errors.New("LOG_SERVICE_ENCRYPTION_KEY must be a base64-encoded 32-byte key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errors.New("cannot initialize credential encryption")
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, errors.New("cannot initialize credential encryption")
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("log-services/test-fingerprint/v1"))
	return &Vault{aead: aead, fingerprintKey: mac.Sum(nil)}, nil
}

// Encrypt authenticates each password against its immutable revision identity and envelope version.
func (v *Vault) Encrypt(password, revision string) ([]byte, error) {
	return append([]byte{1}, v.aead.Seal(nil, nil, []byte(password), []byte("log-services/password/v1/"+revision))...), nil
}

// Decrypt rejects unknown envelopes, tampering and ciphertext copied into a different revision.
func (v *Vault) Decrypt(data []byte, revision string) (string, error) {
	if len(data) < 1 || data[0] != 1 {
		return "", errors.New("unsupported credential envelope")
	}
	plain, err := v.aead.Open(nil, nil, data[1:], []byte("log-services/password/v1/"+revision))
	if err != nil {
		return "", errors.New("cannot decrypt saved credential; verify the encryption key")
	}
	return string(plain), nil
}

// EncryptPeerCredential binds a one-time peer bearer token to its immutable local revision and distinct purpose.
func (v *Vault) EncryptPeerCredential(token, revision string) ([]byte, error) {
	return append([]byte{1}, v.aead.Seal(nil, nil, []byte(token), []byte("log-services/peer-credential/v1/"+revision))...), nil
}

// DecryptPeerCredential prevents database passwords or another peer revision from becoming a network token.
func (v *Vault) DecryptPeerCredential(data []byte, revision string) (string, error) {
	if len(data) < 1 || data[0] != 1 {
		return "", errors.New("unsupported peer credential envelope")
	}
	plain, err := v.aead.Open(nil, nil, data[1:], []byte("log-services/peer-credential/v1/"+revision))
	if err != nil {
		return "", errors.New("cannot decrypt peer credential; verify the encryption key")
	}
	return string(plain), nil
}

// Fingerprint binds a test to exact settings without storing a reusable password digest.
func (v *Vault) Fingerprint(data []byte) string {
	mac := hmac.New(sha256.New, v.fingerprintKey)
	mac.Write(data)
	return hex.EncodeToString(mac.Sum(nil))
}
