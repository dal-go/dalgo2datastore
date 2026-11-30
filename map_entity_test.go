package dalgo2datastore

import (
	"reflect"
	"testing"

	"cloud.google.com/go/datastore"
)

func TestMapEntityLoadsPropertiesIntoTheMap(t *testing.T) {
	var m map[string]any
	e := mapEntity{m: &m}
	err := e.Load([]datastore.Property{
		{Name: "Country", Value: "IE"},
		{Name: "Population", Value: int64(42)},
		{Name: "Address", Value: &datastore.Entity{Properties: []datastore.Property{{Name: "City", Value: "Dublin"}}}},
		{Name: "Tags", Value: []any{"a", &datastore.Entity{Properties: []datastore.Property{{Name: "N", Value: int64(1)}}}}},
		{Name: "Empty", Value: (*datastore.Entity)(nil)},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"Country":    "IE",
		"Population": int64(42),
		"Address":    map[string]any{"City": "Dublin"},
		"Tags":       []any{"a", map[string]any{"N": int64(1)}},
		"Empty":      nil,
	}
	if !reflect.DeepEqual(m, want) {
		t.Fatalf("loaded %#v, want %#v", m, want)
	}
}

func TestMapEntitySaveRoundTrips(t *testing.T) {
	m := map[string]any{
		"Country": "IE",
		"Address": map[string]any{"City": "Dublin"},
		"Tags":    []any{"a", map[string]any{"N": int64(1)}},
	}
	properties, err := mapEntity{m: &m}.Save()
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err = (mapEntity{m: &back}).Load(properties); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back, m) {
		t.Fatalf("round trip %#v, want %#v", back, m)
	}
	for _, p := range properties {
		if p.Name == "Address" {
			if _, ok := p.Value.(*datastore.Entity); !ok {
				t.Fatalf("nested map saved as %T, want *datastore.Entity", p.Value)
			}
		}
	}
}

func TestDatastoreDstWrapsOnlyMaps(t *testing.T) {
	m := map[string]any{}
	if _, ok := datastoreDst(&m).(mapEntity); !ok {
		t.Error("*map[string]any is not wrapped")
	}
	if _, ok := datastoreDst(m).(mapEntity); !ok {
		t.Error("map[string]any is not wrapped")
	}
	var nilPtr *map[string]any
	if got := datastoreDst(nilPtr); got != any(nilPtr) {
		t.Errorf("nil *map was wrapped: %T", got)
	}
	var nilMap map[string]any
	if _, ok := datastoreDst(nilMap).(mapEntity); ok {
		t.Error("nil map was wrapped")
	}
	type city struct{ Name string }
	c := &city{}
	if got := datastoreDst(c); got != any(c) {
		t.Errorf("struct pointer was wrapped: %T", got)
	}
}

func TestMapEntityKeepsUnindexedPropertiesUnindexed(t *testing.T) {
	m := map[string]any{}
	e := mapEntity{m: &m, noIndex: map[string]bool{}}
	if err := e.Load([]datastore.Property{
		{Name: "Body", Value: "long text", NoIndex: true},
		{Name: "Title", Value: "t"},
	}); err != nil {
		t.Fatal(err)
	}
	m["Title"] = "changed"
	m["New"] = int64(1)
	properties, err := e.Save()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range properties {
		if want := p.Name == "Body"; p.NoIndex != want {
			t.Errorf("%s NoIndex = %v, want %v", p.Name, p.NoIndex, want)
		}
	}
}
