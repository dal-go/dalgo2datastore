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

func TestMapEntityKeepsNestedUnindexedPropertiesUnindexed(t *testing.T) {
	m := map[string]any{}
	e := mapEntity{m: &m, noIndex: map[string]bool{}}
	nested := &datastore.Entity{Properties: []datastore.Property{
		{Name: "Body", Value: "long", NoIndex: true},
		{Name: "Title", Value: "t"},
	}}
	if err := e.Load([]datastore.Property{
		{Name: "Post", Value: nested},
		{Name: "Posts", Value: []any{&datastore.Entity{Properties: []datastore.Property{{Name: "Body", Value: "b", NoIndex: true}}}}},
	}); err != nil {
		t.Fatal(err)
	}
	properties, err := e.Save()
	if err != nil {
		t.Fatal(err)
	}
	flags := map[string]bool{}
	var walk func(prefix string, ps []datastore.Property)
	walk = func(prefix string, ps []datastore.Property) {
		for _, p := range ps {
			path := joinPath(prefix, p.Name)
			flags[path] = p.NoIndex
			switch v := p.Value.(type) {
			case *datastore.Entity:
				walk(path, v.Properties)
			case []any:
				for _, item := range v {
					if ent, ok := item.(*datastore.Entity); ok {
						walk(path, ent.Properties)
					}
				}
			}
		}
	}
	walk("", properties)
	if !flags["Post.Body"] || flags["Post.Title"] || !flags["Posts.Body"] {
		t.Fatalf("NoIndex flags = %v", flags)
	}
}

func TestMapEntitySavesTypedSlicesAndMaps(t *testing.T) {
	m := map[string]any{
		"Tags":   []string{"a", "b"},
		"Rows":   []map[string]any{{"N": 1}},
		"Labels": map[string]string{"k": "v"},
		"Small":  uint16(7),
		"Blob":   []byte{1},
	}
	properties, err := mapEntity{m: &m}.Save()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]any{}
	for _, p := range properties {
		got[p.Name] = p.Value
	}
	if !reflect.DeepEqual(got["Tags"], []any{"a", "b"}) {
		t.Errorf("Tags = %#v", got["Tags"])
	}
	if rows, ok := got["Rows"].([]any); !ok || len(rows) != 1 {
		t.Errorf("Rows = %#v", got["Rows"])
	} else if _, ok := rows[0].(*datastore.Entity); !ok {
		t.Errorf("Rows[0] = %T, want *datastore.Entity", rows[0])
	}
	if _, ok := got["Labels"].(*datastore.Entity); !ok {
		t.Errorf("Labels = %T", got["Labels"])
	}
	if got["Small"] != int64(7) {
		t.Errorf("Small = %#v", got["Small"])
	}
	if !reflect.DeepEqual(got["Blob"], []byte{1}) {
		t.Errorf("Blob = %#v", got["Blob"])
	}
	bad := map[string]any{"M": map[int]string{1: "x"}}
	if _, err := (mapEntity{m: &bad}).Save(); err == nil {
		t.Error("a map with non-string keys was saved")
	}
}

func TestMapEntitySavesNamedScalarTypes(t *testing.T) {
	type status string
	type flag bool
	type score float32
	m := map[string]any{"Status": status("open"), "On": flag(true), "Score": score(1.5)}
	properties, err := mapEntity{m: &m}.Save()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]any{}
	for _, p := range properties {
		got[p.Name] = p.Value
	}
	if got["Status"] != "open" || got["On"] != true || got["Score"] != float64(1.5) {
		t.Fatalf("got %#v", got)
	}
}
