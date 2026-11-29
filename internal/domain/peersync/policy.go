package peersync

// FieldScope resolves the reviewed policy; intent is required for shared schedule metadata/corner assignment.
// Weight verification is owned by the event planning/verification desk in this first policy.
func FieldScope(entity, field string, intent OwnershipScope) (OwnershipScope, bool) {
	rule, ok := fieldPolicy[entity][field]
	if !ok {
		return "", false
	}
	if rule == "intent" {
		if intent != Planning && intent != Execution {
			return "", false
		}
		return intent, true
	}
	return OwnershipScope(rule), true
}

var fieldPolicy = map[string]map[string]string{
	"age_group": {
		"external_id": "planning",
		"name":        "planning",
		"min_age":     "planning",
		"max_age":     "planning",
	},
	"athletes": {
		"national_id": "planning",
		"name":        "planning",
		"gender":      "planning",
		"dob":         "planning",
		"avatar":      "planning",
	},
	"category": {
		"code":        "planning",
		"external_id": "planning",
		"name":        "planning",
		"min_athlete": "planning",
		"max_athlete": "planning",
	},
	"contingent": {
		"external_id": "planning",
		"events_id":   "planning",
		"name":        "planning",
		"flag":        "planning",
	},
	"draw": {
		"pool":                "planning",
		"draw_type":           "planning",
		"events_id":           "planning",
		"weight_id":           "planning",
		"match_schedule_id":   "planning",
		"draw_number":         "planning",
		"corner":              "planning",
		"participant_team_id": "planning",
		"created_at":          "planning",
		"created_by":          "planning",
		"updated_at":          "planning",
		"updated_by":          "planning",
	},
	"events": {
		"external_id": "planning",
		"name":        "planning",
		"arena":       "planning",
	},
	"final_score": {
		"score_type":          "execution",
		"score":               "execution",
		"match_schedule_id":   "execution",
		"participant_team_id": "execution",
		"round":               "execution",
		"increment":           "execution",
		"created_at":          "execution",
		"created_by":          "execution",
	},
	"match_schedule": {
		"events_id":              "planning",
		"weight_id":              "planning",
		"arena":                  "planning",
		"schedule_type":          "planning",
		"bracket_number":         "planning",
		"schedule_number":        "planning",
		"pool":                   "planning",
		"round":                  "planning",
		"qualification":          "planning",
		"red_corner":             "intent",
		"blue_corner":            "intent",
		"date":                   "planning",
		"session":                "planning",
		"winner":                 "execution",
		"next_match_schedule_id": "planning",
		"next_corner":            "planning",
		"status":                 "execution",
		"properties":             "execution",
		"created_at":             "planning",
		"updated_at":             "intent",
		"created_by":             "planning",
		"updated_by":             "intent",
	},
	"match_schedule_calls": {
		"match_schedule_id":   "execution",
		"participant_team_id": "execution",
		"call_count":          "execution",
		"created_at":          "execution",
		"created_by":          "execution",
	},
	"participant": {
		"external_id":         "planning",
		"athletes_id":         "planning",
		"valid":               "planning",
		"participant_team_id": "planning",
	},
	"participant_team": {
		"weight_id":     "planning",
		"contingent_id": "planning",
		"events_id":     "planning",
	},
	"scores": {
		"score_type":          "execution",
		"score":               "execution",
		"match_schedule_id":   "execution",
		"participant_team_id": "execution",
		"round":               "execution",
		"increment":           "execution",
		"status":              "execution",
		"created_at":          "execution",
		"created_by":          "execution",
	},
	"weight": {
		"external_id":     "planning",
		"category_id":     "planning",
		"age_group_id":    "planning",
		"weight_class_id": "planning",
		"gender":          "planning",
		"min_weight":      "planning",
		"max_weight":      "planning",
	},
	"weight_class": {
		"external_id": "planning",
		"name":        "planning",
	},
	"weight_verification": {
		"participant_team_id": "planning",
		"weight_id":           "planning",
		"verified_by":         "planning",
		"verified_at":         "planning",
		"status":              "planning",
	},
	"weight_verification_calls": {
		"weight_verification_id": "planning",
		"call_count":             "planning",
		"created_at":             "planning",
		"created_by":             "planning",
	},
	"winner": {
		"events_id":           "execution",
		"participant_team_id": "execution",
		"contingent_id":       "execution",
		"match_schedule_id":   "execution",
		"weight_id":           "execution",
		"rank":                "execution",
		"winner_status":       "execution",
	},
}
