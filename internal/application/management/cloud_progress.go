package management

import "time"

// CloudSubscriptionProgress exposes committed feed/receipt positions without payloads or protected configuration.
type CloudSubscriptionProgress struct {
	ID                string `json:"id"`
	Generation        uint64 `json:"generation"`
	PeerNodeID        string `json:"peer_node_id"`
	Enabled           bool   `json:"enabled"`
	Revoked           bool   `json:"revoked"`
	SnapshotRequired  bool   `json:"snapshot_required"`
	PublishedPosition uint64 `json:"published_position"`
	IssuedPosition    uint64 `json:"issued_position"`
	ReceivedPosition  uint64 `json:"received_position"`
	AppliedPosition   uint64 `json:"applied_position"`
	RetainedFrom      uint64 `json:"retained_from"`
}

// CloudPullProgress separates local durable watermarks from the last cloud acknowledgment and connectivity waits.
type CloudPullProgress struct {
	ID                   string     `json:"id"`
	PeerNodeID           string     `json:"peer_node_id"`
	SubscriptionID       string     `json:"subscription_id"`
	Generation           uint64     `json:"generation"`
	Enabled              bool       `json:"enabled"`
	Revoked              bool       `json:"revoked"`
	SnapshotRequired     bool       `json:"snapshot_required"`
	NeedsAttention       bool       `json:"needs_attention"`
	InProgress           bool       `json:"in_progress"`
	ReceivedPosition     uint64     `json:"received_position"`
	AppliedPosition      uint64     `json:"applied_position"`
	AcknowledgedReceived uint64     `json:"acknowledged_received"`
	AcknowledgedApplied  uint64     `json:"acknowledged_applied"`
	Attempts             int        `json:"attempts"`
	MaxAttempts          int        `json:"max_attempts"`
	ConnectionWaits      int        `json:"connection_waits"`
	LastPollAt           *time.Time `json:"last_poll_at"`
	NextPollAt           time.Time  `json:"next_poll_at"`
	ErrorCode            *string    `json:"error_code"`
}
