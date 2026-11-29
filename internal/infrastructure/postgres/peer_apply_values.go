package postgres

import (
	"bytes"
	"encoding/json"
)

// validJSONColumn rejects implicit PostgreSQL scalar coercions that were not present in the typed source row.
// Concrete numeric ranges, enum values and date parsing remain PostgreSQL's responsibility.
func validJSONColumn(raw json.RawMessage, category, name string, nullable bool) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil {
		return false
	}
	if value == nil {
		return nullable
	}
	if name == "json" || name == "jsonb" {
		return true
	}
	switch category {
	case "S", "E", "D":
		_, ok := value.(string)
		return ok
	case "B":
		_, ok := value.(bool)
		return ok
	case "N":
		_, ok := value.(json.Number)
		return ok
	}
	return false
}
