// Package peerhttp serves the authenticated peer protocol separately from private operator management.
package peerhttp

import (
	domain "github.com/jawimanagement/log-services/internal/domain/peersync"
	"github.com/jawimanagement/log-services/internal/infrastructure/peerwire"
)

const MaxBodyBytes = domain.MaxGroupBytes + 4096

// decodeGroup preserves the existing strict receiver contract through the shared boundary codec.
func decodeGroup(data []byte) (domain.Group, error) { return peerwire.DecodeGroup(data) }
