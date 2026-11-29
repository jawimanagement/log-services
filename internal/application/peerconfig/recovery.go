package peerconfig

import (
	"context"
	"time"
)

// ApplicationRef identifies immutable original content independently of its sender or delivery route.
type ApplicationRef struct {
	OriginNodeID string `json:"origin_node_id"`
	GroupID      string `json:"group_id"`
}

// IncomingApplication exposes application progress without captured business fields or credentials.
type IncomingApplication struct {
	ApplicationRef
	EventID       string    `json:"event_id"`
	Sequence      uint64    `json:"sequence"`
	State         string    `json:"state"`
	Attempts      int       `json:"attempts"`
	MaxAttempts   int       `json:"max_attempts"`
	ClaimCount    int       `json:"claim_count"`
	ReceivedAt    time.Time `json:"received_at"`
	NextAttemptAt time.Time `json:"next_attempt_at"`
	ErrorCode     *string   `json:"error_code"`
}

// ApplicationPage follows stable acceptance order; resolving one page never hides later blocked groups.
type ApplicationPage struct {
	Items []IncomingApplication `json:"items"`
	Next  *ApplicationRef       `json:"next"`
}

// ApplicationAttempt contains only operational diagnostics, never raw errors or event payloads.
type ApplicationAttempt struct {
	ClaimNumber int        `json:"claim_number"`
	Outcome     string     `json:"outcome"`
	StartedAt   time.Time  `json:"started_at"`
	FinishedAt  *time.Time `json:"finished_at"`
	ErrorCode   *string    `json:"error_code"`
}

// AttemptPage walks newest-first history in bounded pages without losing earlier retry cycles.
type AttemptPage struct {
	Items      []ApplicationAttempt `json:"items"`
	NextBefore *int                 `json:"next_before"`
}

// RecoveryStore selects only incoming recovery reads and the atomic audited retry transition.
type RecoveryStore interface {
	ListIncoming(context.Context, ApplicationRef) (ApplicationPage, error)
	ListApplicationAttempts(context.Context, ApplicationRef, int) (AttemptPage, error)
	RetryIncoming(context.Context, ApplicationRef, string) error
}

// Applications lists unresolved groups oldest-first using the prior page's exact original identity.
func (s *Service) Applications(ctx context.Context, after ApplicationRef) (ApplicationPage, error) {
	if after != (ApplicationRef{}) && !validApplication(after) {
		return ApplicationPage{}, invalid("Use both original node and group identities for the page cursor")
	}
	return s.Store.ListIncoming(ctx, after)
}

// ApplicationHistory reads up to 25 attempts below an optional exclusive claim-number cursor.
func (s *Service) ApplicationHistory(ctx context.Context, ref ApplicationRef, before int) (AttemptPage, error) {
	if !validApplication(ref) || before < 0 || before > 2147483647 {
		return AttemptPage{}, invalid("Invalid incoming update identity or history cursor")
	}
	return s.Store.ListApplicationAttempts(ctx, ref, before)
}

// RetryApplication requeues the same failed original; normal receipt, ownership and predecessor checks still apply.
func (s *Service) RetryApplication(ctx context.Context, ref ApplicationRef, actor string) error {
	if !validApplication(ref) || !idPattern.MatchString(actor) {
		return invalid("Invalid incoming update or operator identity")
	}
	if !s.Flags.Apply {
		return &Error{Status: 409, Code: "APPLICATION_DISABLED", Message: "The running service does not have incoming application enabled"}
	}
	return s.Store.RetryIncoming(ctx, ref, actor)
}

// validApplication requires the canonical node/group pair; neither component can widen the recovery scope.
func validApplication(ref ApplicationRef) bool {
	return idPattern.MatchString(ref.OriginNodeID) && idPattern.MatchString(ref.GroupID)
}
