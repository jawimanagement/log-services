package peersync

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

// CanonicalBytes normalizes object key order and whitespace using the v1 Go JSON profile.
// Numbers preserve their JSON spelling; this is intentionally not an RFC 8785 implementation.
func (g Group) CanonicalBytes() ([]byte, error) {
	if err := g.validateContent(); err != nil {
		return nil, err
	}
	g.Digest = ""
	raw, err := json.Marshal(g)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxGroupBytes {
		return nil, errors.New("group exceeds byte limit")
	}
	value, err := canonicalValue(raw)
	if err != nil {
		return nil, err
	}
	object := value.(map[string]any)
	delete(object, "digest")
	return json.Marshal(object)
}

// ContentDigest computes integrity from immutable group content without trusting the supplied digest.
func (g Group) ContentDigest() (string, error) {
	content, err := g.CanonicalBytes()
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(content)
	return hex.EncodeToString(digest[:]), nil
}

// canonicalValue rejects duplicate object keys, trailing data and overly deep/unbounded JSON.
func canonicalValue(raw []byte) (any, error) {
	if len(raw) > MaxGroupBytes || !utf8.Valid(raw) {
		return nil, errors.New("invalid JSON bytes")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	value, err := readValue(decoder, 0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("unexpected trailing JSON")
	}
	return value, nil
}

// readValue builds a deterministic object representation while rejecting duplicate keys at every depth.
func readValue(decoder *json.Decoder, depth int) (any, error) {
	if depth > 32 {
		return nil, errors.New("JSON nesting exceeds limit")
	}
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	delim, container := token.(json.Delim)
	if !container {
		return token, nil
	}
	switch delim {
	case '{':
		object := map[string]any{}
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyToken.(string)
			if !ok {
				return nil, errors.New("invalid object key")
			}
			if _, exists := object[key]; exists {
				return nil, errors.New("duplicate JSON key")
			}
			value, err := readValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
			object[key] = value
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return nil, errors.New("invalid object ending")
		}
		return object, nil
	case '[':
		array := []any{}
		for decoder.More() {
			value, err := readValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return nil, errors.New("invalid array ending")
		}
		return array, nil
	default:
		return nil, errors.New("unexpected JSON delimiter")
	}
}
