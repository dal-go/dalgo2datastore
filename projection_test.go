package dalgo2datastore

import (
	"errors"
	"reflect"
	"testing"
	"time"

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
	_ = p.apply(m)
	if !reflect.DeepEqual(m, map[string]any{"Country": "IE"}) {
		t.Errorf("map: %v", m)
	}
	pm := &map[string]any{"Country": "IE", "Population": 5}
	_ = p.apply(pm)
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
	_ = p.apply(c)
	if *c != (city{Country: "IE", Code: "D", hidden: "h"}) {
		t.Errorf("struct: %+v", *c)
	}

	// Nil projection, nil data and nil pointers are left alone.
	var none fieldProjection
	m2 := map[string]any{"Population": 5}
	if err := none.apply(m2); err != nil || len(m2) != 1 {
		t.Errorf("nil projection: %v %v", err, m2)
	}
	for _, data := range []any{nil, (*map[string]any)(nil), (*city)(nil)} {
		if err := p.apply(data); err != nil {
			t.Errorf("apply(%T) = %v", data, err)
		}
	}
	// Data the projection cannot narrow is refused, not returned whole.
	n := 3
	for _, data := range []any{&n, city{}, []string{"a"}} {
		if err := p.apply(data); !errors.Is(err, dal.ErrNotSupported) {
			t.Errorf("apply(%T) = %v, want ErrNotSupported", data, err)
		}
	}
}

func TestFieldProjectionEmbeddedAndFlattenedStructs(t *testing.T) {
	type Base struct {
		Name  string
		Owner string
	}
	type Address struct{ City string }
	type city struct {
		Base
		Address Address `datastore:",flatten"`
		Country string
	}
	c := &city{Base: Base{Name: "Dublin", Owner: "x"}, Address: Address{City: "D"}, Country: "IE"}
	p := fieldProjection{"Name": {}, "Address": {}}
	if err := p.apply(c); err != nil {
		t.Fatal(err)
	}
	want := city{Base: Base{Name: "Dublin"}}
	if *c != want {
		t.Fatalf("got %+v, want %+v (promoted Name kept, flatten zeroed, the rest zeroed)", *c, want)
	}
}

type auditInfo struct{ SSN string }

func TestFieldProjectionUnexportedEmbeddedAndLeafStructs(t *testing.T) {
	type withAudit struct {
		auditInfo
		Name string
	}
	// The Datastore client loads an unexported embedded struct's exported
	// fields as top-level properties, so an unselected one must be zeroed.
	a := &withAudit{auditInfo: auditInfo{SSN: "secret"}, Name: "Dublin"}
	if err := (fieldProjection{"Name": {}}).apply(a); err != nil || a.SSN != "" || a.Name != "Dublin" {
		t.Fatalf("apply = %v, got %+v; want SSN zeroed and Name kept", err, *a)
	}
	// Selected, or already empty, it is fine.
	if err := (fieldProjection{"Name": {}, "SSN": {}}).apply(&withAudit{auditInfo: auditInfo{SSN: "s"}}); err != nil {
		t.Fatalf("selected SSN: %v", err)
	}
	if err := (fieldProjection{"Name": {}}).apply(&withAudit{Name: "x"}); err != nil {
		t.Fatalf("empty SSN: %v", err)
	}
	type withTime struct {
		time.Time
		Name string
	}
	w := &withTime{Time: time.Unix(1, 0), Name: "x"}
	if err := (fieldProjection{"Name": {}}).apply(w); err != nil || !w.Time.IsZero() {
		t.Fatalf("embedded time.Time not zeroed: %v %v", err, w.Time)
	}
}
