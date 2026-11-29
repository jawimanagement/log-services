package management

import "time"

// PeerForwardProgress exposes bounded safe queue state; remote progress is an observation, not a global guarantee.
type PeerForwardProgress struct {
	ID              string     `json:"id"`
	PeerNodeID      string     `json:"peer_node_id"`
	OriginNodeID    string     `json:"origin_node_id"`
	GroupID         string     `json:"group_id"`
	EventID         string     `json:"event_id"`
	Sequence        uint64     `json:"sequence"`
	State           string     `json:"state"`
	Attempts        int        `json:"attempts"`
	MaxAttempts     int        `json:"max_attempts"`
	ConnectionWaits int        `json:"connection_waits"`
	RemoteState     *string    `json:"remote_state"`
	RemoteCheckedAt *time.Time `json:"remote_checked_at"`
	AcceptedAt      *time.Time `json:"accepted_at"`
	NextAttemptAt   *time.Time `json:"next_attempt_at"`
	ErrorCode       *string    `json:"error_code"`
}
