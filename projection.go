package dalgo2datastore

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"cloud.google.com/go/datastore"

	"github.com/dal-go/dalgo/dal"
)

// fieldProjection is the set of top-level property names a query selects.
// Datastore's own projection queries need every projected property indexed and
// return one row per array element, so a projection is applied to the loaded
// record instead: the whole entity is read, and unselected properties are
// dropped from map data or zeroed in struct data before the record is returned.
type fieldProjection map[string]struct{}

// projectionOf returns the projection a query's columns ask for, nil when the
// query selects whole records, and ok=false for columns this adapter cannot
// project: an alias, an ID or qualified field, an expression, or a wildcard.
func projectionOf(columns []dal.Column) (projection fieldProjection, ok bool) {
	if len(columns) == 0 {
		return nil, true
	}
	projection = make(fieldProjection, len(columns))
	for _, column := range columns {
		if column.Alias != "" || column.Wildcard != nil {
			return nil, false
		}
		var field dal.FieldRef
		switch expression := column.Expression.(type) {
		case dal.FieldRef:
			field = expression
		case *dal.FieldRef:
			if expression == nil {
				return nil, false
			}
			field = *expression
		default:
			return nil, false
		}
		if field.IsID() || field.Source() != "" || field.Name() == "" {
			return nil, false
		}
		projection[field.Name()] = struct{}{}
	}
	return projection, true
}

// apply drops unselected properties from map data and zeroes unselected
// exported fields of struct data (matched by their Datastore property name).
// Data of any other shape cannot be projected, so it is an error: the record
// is not returned rather than returned whole.
func (p fieldProjection) apply(data any) error {
	if p == nil || data == nil {
		return nil
	}
	switch d := data.(type) {
	case map[string]any:
		p.applyToMap(d)
		return nil
	case *map[string]any:
		if d != nil {
			p.applyToMap(*d)
		}
		return nil
	}
	v := reflect.ValueOf(data)
	if v.Kind() != reflect.Pointer || v.Type().Elem().Kind() != reflect.Struct {
		return fmt.Errorf("%w: cannot project columns into %T", dal.ErrNotSupported, data)
	}
	if v.IsNil() {
		return nil
	}
	return p.applyToStruct(v.Elem())
}

// applyToStruct zeroes the exported fields whose property is not selected.
// An embedded struct's fields are stored as top-level properties, so it is
// projected field by field, also when its type is unexported (the Datastore
// client loads those fields too). Where such a field cannot be zeroed through
// reflection, the record is refused rather than returned whole. A `flatten`
// field is stored as dotted Field.Sub properties, which a plain column can
// never select, so it is zeroed. time.Time and GeoPoint are single values.
func (p fieldProjection) applyToStruct(s reflect.Value) error {
	t := s.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		field := s.Field(i)
		if f.Anonymous && f.Type.Kind() == reflect.Struct && !isLeafStruct(f.Type) {
			if _, tagged := f.Tag.Lookup("datastore"); !tagged {
				if err := p.applyToStruct(field); err != nil {
					return err
				}
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		keep := false
		if !datastoreTagHas(f, "flatten") {
			_, keep = p[datastorePropertyName(f)]
		}
		if keep || field.IsZero() {
			continue
		}
		if !field.CanSet() {
			return fmt.Errorf("%w: cannot hide field %s of %s", dal.ErrNotSupported, f.Name, t)
		}
		field.SetZero()
	}
	return nil
}

// isLeafStruct reports whether Datastore stores a struct type as one value.
func isLeafStruct(t reflect.Type) bool {
	return t == reflect.TypeFor[time.Time]() || t == reflect.TypeFor[datastore.GeoPoint]()
}

func datastoreTagHas(f reflect.StructField, option string) bool {
	tag, ok := f.Tag.Lookup("datastore")
	if !ok {
		return false
	}
	_, options, _ := strings.Cut(tag, ",")
	for _, o := range strings.Split(options, ",") {
		if o == option {
			return true
		}
	}
	return false
}

func (p fieldProjection) applyToMap(m map[string]any) {
	for name := range m {
		if _, keep := p[name]; !keep {
			delete(m, name)
		}
	}
}

// datastorePropertyName is the property a struct field is stored under: the
// name in its `datastore` tag, else the field name.
func datastorePropertyName(f reflect.StructField) string {
	if tag, ok := f.Tag.Lookup("datastore"); ok {
		if name, _, _ := strings.Cut(tag, ","); name != "" && name != "-" {
			return name
		}
	}
	return f.Name
}
