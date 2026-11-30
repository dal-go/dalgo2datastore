package dalgo2datastore

import (
	"reflect"
	"testing"

	"github.com/dal-go/dalgo/dal"
)

func TestProjectionOf(t *testing.T) {
	if p, ok := projectionOf(nil); !ok || p != nil {
		t.Fatalf("no columns: %v %v, want nil projection", p, ok)
	}
	name := dal.Field("Name")
	p, ok := projectionOf([]dal.Column{{Expression: dal.Field("Country")}, {Expression: &name}})
	if !ok || !reflect.DeepEqual(p, fieldProjection{"Country": {}, "Name": {}}) {
		t.Fatalf("plain fields: %v %v", p, ok)
	}
	var nilField *dal.FieldRef
	for label, column := range map[string]dal.Column{
		"alias":      {Alias: "c", Expression: dal.Field("Country")},
		"wildcard":   dal.AllColumnsExcept("Population"),
		"id":         {Expression: dal.DocumentID()},
		"qualified":  {Expression: dal.NewFieldRef("other", "Country")},
		"nil field":  {Expression: nilField},
		"expression": {Expression: dal.Constant{Value: 1}},
	} {
		if _, ok := projectionOf([]dal.Column{column}); ok {
			t.Errorf("%s column was accepted", label)
		}
	}
}

func TestFieldProjectionApply(t *testing.T) {
	p := fieldProjection{"Country": {}, "code": {}}

	m := map[string]any{"Country": "IE", "Population": 5, "State": "x"}
	p.apply(m)
	if !reflect.DeepEqual(m, map[string]any{"Country": "IE"}) {
		t.Errorf("map: %v", m)
	}
	pm := &map[string]any{"Country": "IE", "Population": 5}
	p.apply(pm)
	if !reflect.DeepEqual(*pm, map[string]any{"Country": "IE"}) {
		t.Errorf("*map: %v", *pm)
	}

	type city struct {
		Country    string
		Population int
		Code       string `datastore:"code,noindex"`
		Skipped    string `datastore:"-"`
		hidden     string
	}
	c := &city{Country: "IE", Population: 5, Code: "D", Skipped: "s", hidden: "h"}
	p.apply(c)
	if *c != (city{Country: "IE", Code: "D", hidden: "h"}) {
		t.Errorf("struct: %+v", *c)
	}

	// Nil projection, nil pointers and non-struct data are left alone.
	var none fieldProjection
	m2 := map[string]any{"Population": 5}
	none.apply(m2)
	if len(m2) != 1 {
		t.Error("nil projection changed the data")
	}
	p.apply((*map[string]any)(nil))
	p.apply((*city)(nil))
	n := 3
	p.apply(&n)
	if n != 3 {
		t.Error("non-struct pointer changed")
	}
}
