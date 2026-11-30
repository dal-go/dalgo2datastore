package dalgo2datastore

import (
	"fmt"
	"reflect"
	"strings"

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
// is not returned rather than returned whole. Embedded and flattened structs
// are matched by their own field name, so selecting a promoted field zeroes
// the whole embedded struct: that hides too much, never too little.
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
	s := v.Elem()
	t := s.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		if _, keep := p[datastorePropertyName(f)]; !keep {
			s.Field(i).SetZero()
		}
	}
	return nil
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
