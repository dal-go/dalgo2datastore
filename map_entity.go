package dalgo2datastore

import (
	"cloud.google.com/go/datastore"
)

// mapEntity loads and saves a Datastore entity as a map[string]any. The
// Datastore client accepts only struct pointers and PropertyLoadSavers, but
// dalgo callers also read into maps; the access layer, for one, reads a
// shadow record into a *map[string]any to evaluate a row condition before an
// Exists, an Update or a Delete.
type mapEntity struct {
	m *map[string]any
	// noIndex, when set, records which loaded properties were stored
	// unindexed, so a load-modify-save keeps them unindexed.
	noIndex map[string]bool
}

var _ datastore.PropertyLoadSaver = mapEntity{}

// Load sets one map entry per property; a nested entity becomes a nested map.
func (e mapEntity) Load(properties []datastore.Property) error {
	if *e.m == nil {
		*e.m = make(map[string]any, len(properties))
	}
	for _, p := range properties {
		(*e.m)[p.Name] = fromDatastoreValue(p.Value)
		if e.noIndex != nil && p.NoIndex {
			e.noIndex[p.Name] = true
		}
	}
	return nil
}

// Save writes one property per map entry; a nested map becomes a nested entity.
func (e mapEntity) Save() ([]datastore.Property, error) {
	properties := make([]datastore.Property, 0, len(*e.m))
	for name, value := range *e.m {
		properties = append(properties, datastore.Property{
			Name: name, Value: toDatastoreValue(value), NoIndex: e.noIndex[name],
		})
	}
	return properties, nil
}

func fromDatastoreValue(value any) any {
	switch v := value.(type) {
	case *datastore.Entity:
		if v == nil {
			return nil
		}
		m := make(map[string]any, len(v.Properties))
		for _, p := range v.Properties {
			m[p.Name] = fromDatastoreValue(p.Value)
		}
		return m
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = fromDatastoreValue(item)
		}
		return out
	default:
		return value
	}
}

func toDatastoreValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		entity := &datastore.Entity{Properties: make([]datastore.Property, 0, len(v))}
		for name, item := range v {
			entity.Properties = append(entity.Properties, datastore.Property{Name: name, Value: toDatastoreValue(item)})
		}
		return entity
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = toDatastoreValue(item)
		}
		return out
	default:
		return value
	}
}

// datastoreDst returns what the Datastore client should load into or save
// from for record data: a map, or a pointer to one, is wrapped in mapEntity;
// anything else is passed through unchanged.
func datastoreDst(data any) any {
	switch d := data.(type) {
	case *map[string]any:
		if d != nil {
			return mapEntity{m: d}
		}
	case map[string]any:
		if d != nil {
			return mapEntity{m: &d}
		}
	}
	return data
}
