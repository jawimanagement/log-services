package management

// SnapshotProgress reports bounded recovery checkpoints without exposing event rows, scope grants or page content.
type SnapshotProgress struct {
	ID          string  `json:"id"`
	Direction   string  `json:"direction"`
	PeerNodeID  string  `json:"peer_node_id"`
	State       string  `json:"state"`
	Pages       int     `json:"pages"`
	TotalPages  int     `json:"total_pages"`
	Bytes       int64   `json:"bytes"`
	Attempts    int     `json:"attempts"`
	MaxAttempts int     `json:"max_attempts"`
	InProgress  bool    `json:"in_progress"`
	ErrorCode   *string `json:"error_code"`
}
