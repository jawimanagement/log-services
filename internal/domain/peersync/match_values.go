package peersync

import (
	"encoding/json"
	"errors"
	"math"
)

// RelationValues exposes business references without carrying SQL or account credentials into domain checks.
type RelationValues map[string]map[string]json.RawMessage

// ValidateRelations prevents a valid FK ID from crossing event/arena boundaries or scoring another match's team.
func ValidateRelations(kind, event string, arena int, execution bool, row map[string]json.RawMessage, parents RelationValues) error {
	for _, parent := range parents {
		if raw, exists := parent["events_id"]; exists && textValue(raw) != event {
			return errors.New("related record belongs to another event")
		}
	}
	if execution {
		if match := parents["match_schedule_id"]; match != nil {
			var assigned int
			if json.Unmarshal(match["arena"], &assigned) != nil || assigned != arena {
				return errors.New("related match belongs to another arena")
			}
			if team := textValue(row["participant_team_id"]); team != "" && team != textValue(match["red_corner"]) && team != textValue(match["blue_corner"]) {
				return errors.New("team is not a related match corner")
			}
		}
	}
	if kind == "match_schedule" {
		winner := textValue(row["winner"])
		if winner != "" && winner != textValue(row["red_corner"]) && winner != textValue(row["blue_corner"]) {
			return errors.New("winner is not a match corner")
		}
	}
	if kind == "match_schedule_calls" {
		var count int
		if json.Unmarshal(row["call_count"], &count) != nil || count < 1 || count > 3 {
			return errors.New("match call count must be between one and three")
		}
	}
	return nil
}

// ValidateMatchPatch mirrors the core schedule value rules while PostgreSQL enforces concrete scalar types/FKs.
// JSON properties are checked when patched; this does not reinterpret untouched historical JSON or supply defaults.
func ValidateMatchPatch(fields map[string]json.RawMessage) error {
	if raw, exists := fields["status"]; exists {
		switch textValue(raw) {
		case "pending", "running", "finished":
		default:
			return errors.New("invalid match status")
		}
	}
	for _, key := range []string{"schedule_number", "bracket_number"} {
		if raw, exists := fields[key]; exists && string(raw) != "null" {
			var value float64
			if json.Unmarshal(raw, &value) != nil || value < 0 || value != math.Trunc(value) {
				return errors.New("invalid schedule number")
			}
		}
	}
	if raw, exists := fields["properties"]; exists {
		var properties map[string]json.RawMessage
		if json.Unmarshal(raw, &properties) != nil || properties == nil {
			return errors.New("invalid match properties")
		}
		for _, corner := range []string{"red", "blue"} {
			var value struct {
				Status string `json:"status"`
				Score  struct {
					Total *float64 `json:"total"`
				} `json:"score"`
				Winner struct {
					Status  *string         `json:"status"`
					Remarks json.RawMessage `json:"remarks"`
				} `json:"winner_status"`
			}
			if json.Unmarshal(properties[corner], &value) != nil || value.Score.Total == nil || math.IsNaN(*value.Score.Total) || math.IsInf(*value.Score.Total, 0) {
				return errors.New("invalid corner score")
			}
			switch value.Status {
			case "pending", "valid", "disqualified", "surrendered":
			default:
				return errors.New("invalid athlete status")
			}
			if value.Winner.Status != nil {
				switch *value.Winner.Status {
				case "pending", "winner", "loser", "draw":
				default:
					return errors.New("invalid winner status")
				}
			}
			if len(value.Winner.Remarks) == 0 {
				return errors.New("missing winner remarks")
			}
			if string(value.Winner.Remarks) != "null" {
				var remarks string
				if json.Unmarshal(value.Winner.Remarks, &remarks) != nil {
					return errors.New("invalid winner remarks")
				}
			}
		}
	}
	return nil
}

// textValue reads optional nullable foreign-key values without converting nonstrings into identifiers.
func textValue(raw json.RawMessage) string {
	var value string
	_ = json.Unmarshal(raw, &value)
	return value
}
