package dalgo2datastore

import (
	"fmt"
	"time"

	"github.com/dal-go/record/update"
)

// applyUpdates sets each update's value at its field path in data, storing the
// value as given: an int stays an integer, a time.Time stays a timestamp.
// update.DeleteField removes the field, and update.ServerTimestamp stores the
// current time (UTC). Intermediate maps are created as needed; a path through
// a value that is not a map is an error.
func applyUpdates(data map[string]any, updates []update.Update, now func() time.Time) error {
	for _, u := range updates {
		path := []string(u.FieldPath())
		if len(path) == 0 {
			if name := u.FieldName(); name != "" {
				path = []string{name}
			}
		}
		if len(path) == 0 {
			return fmt.Errorf("update has neither a field name nor a field path")
		}
		parent := data
		for i, name := range path[:len(path)-1] {
			next, exists := parent[name]
			if !exists || next == nil {
				if u.Value() == update.DeleteField {
					parent = nil
					break
				}
				child := map[string]any{}
				parent[name] = child
				parent = child
				continue
			}
			child, isMap := next.(map[string]any)
			if !isMap {
				return fmt.Errorf("field %v is not a map, so %v cannot be set", path[:i+1], path)
			}
			parent = child
		}
		if parent == nil {
			continue // deleting under a missing parent: nothing to delete
		}
		leaf := path[len(path)-1]
		switch value := u.Value(); value {
		case update.DeleteField:
			delete(parent, leaf)
		case update.ServerTimestamp:
			parent[leaf] = now().UTC()
		default:
			parent[leaf] = value
		}
	}
	return nil
}
