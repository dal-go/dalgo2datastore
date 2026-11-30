package dalgo2datastore

import (
	"fmt"
	"reflect"

	"cloud.google.com/go/datastore"
)

// mapEntity loads and saves a Datastore entity as a map[string]any. The
// Datastore client accepts only struct pointers and PropertyLoadSavers, but
// dalgo callers also read into maps; the access layer, for one, reads a
// shadow record into a *map[string]any to evaluate a row condition before an
// Exists, an Update or a Delete.
type mapEntity struct {
	m *map[string]any
	// noIndex, when set, records the dotted paths of properties that were
	// stored unindexed, at any depth (array elements share their property's
	// path), so a load-modify-save keeps them unindexed.
	noIndex map[string]bool
}

var _ datastore.PropertyLoadSaver = mapEntity{}

// Load sets one map entry per property; a nested entity becomes a nested map.
func (e mapEntity) Load(properties []datastore.Property) error {
	if *e.m == nil {
		*e.m = make(map[string]any, len(properties))
	}
	for _, p := range properties {
		(*e.m)[p.Name] = e.fromDatastoreValue(p.Value, p.Name, p.NoIndex)
	}
	return nil
}

// Save writes one property per map entry; a nested map becomes a nested entity.
func (e mapEntity) Save() ([]datastore.Property, error) {
	return e.properties(*e.m, "")
}

func (e mapEntity) properties(m map[string]any, prefix string) ([]datastore.Property, error) {
	properties := make([]datastore.Property, 0, len(m))
	for name, value := range m {
		path := joinPath(prefix, name)
		converted, err := e.toDatastoreValue(value, path)
		if err != nil {
			return nil, fmt.Errorf("property %s: %w", path, err)
		}
		properties = append(properties, datastore.Property{Name: name, Value: converted, NoIndex: e.noIndex[path]})
	}
	return properties, nil
}

func joinPath(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

func (e mapEntity) fromDatastoreValue(value any, path string, noIndex bool) any {
	if noIndex && e.noIndex != nil {
		e.noIndex[path] = true
	}
	switch v := value.(type) {
	case *datastore.Entity:
		if v == nil {
			return nil
		}
		m := make(map[string]any, len(v.Properties))
		for _, p := range v.Properties {
			m[p.Name] = e.fromDatastoreValue(p.Value, joinPath(path, p.Name), p.NoIndex)
		}
		return m
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = e.fromDatastoreValue(item, path, false)
		}
		return out
	default:
		return value
	}
}

// toDatastoreValue converts a map value to a Datastore property value: a map
// with string keys becomes an entity, and a slice (other than []byte) becomes
// []any, both at any depth and of any element type.
func (e mapEntity) toDatastoreValue(value any, path string) (any, error) {
	switch v := value.(type) {
	case nil, []byte:
		return value, nil
	case map[string]any:
		properties, err := e.properties(v, path)
		if err != nil {
			return nil, err
		}
		return &datastore.Entity{Properties: properties}, nil
	case []any:
		return e.sliceValue(reflect.ValueOf(v), path)
	}
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return value, nil // a byte slice or array is a blob
		}
		return e.sliceValue(rv, path)
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return nil, fmt.Errorf("map keys must be strings, got %s", rv.Type().Key())
		}
		m := make(map[string]any, rv.Len())
		for _, key := range rv.MapKeys() {
			m[key.String()] = rv.MapIndex(key).Interface()
		}
		return e.toDatastoreValue(m, path)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return int64(rv.Uint()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32:
		return rv.Int(), nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	case reflect.Int64:
		return rv.Int(), nil
	case reflect.String:
		return rv.String(), nil // also a named string type
	case reflect.Bool:
		return rv.Bool(), nil
	}
	return value, nil
}

func (e mapEntity) sliceValue(rv reflect.Value, path string) (any, error) {
	out := make([]any, rv.Len())
	for i := range out {
		item, err := e.toDatastoreValue(rv.Index(i).Interface(), path)
		if err != nil {
			return nil, fmt.Errorf("element %d: %w", i, err)
		}
		out[i] = item
	}
	return out, nil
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
