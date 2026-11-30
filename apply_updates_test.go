package dalgo2datastore

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

func TestApplyUpdatesStoresRawValues(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.FixedZone("x", 3600))
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	data := map[string]any{"Count": int64(1), "Old": "x", "Address": map[string]any{"City": "Cork"}}
	err := applyUpdates(data, []update.Update{
		update.ByFieldName("Count", 5),
		update.ByFieldName("Big", int64(1)<<60),
		update.ByFieldName("At", when),
		update.ByFieldName("Blob", []byte{0, 1}),
		update.ByFieldName("Stamp", update.ServerTimestamp),
		update.DeleteByFieldName("Old"),
		update.ByFieldPath(update.FieldPath{"Address", "City"}, "Dublin"),
		update.ByFieldPath(update.FieldPath{"New", "Deep"}, true),
		update.DeleteByFieldPath("Missing", "Child"),
	}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"Count":   5,
		"Big":     int64(1) << 60,
		"At":      when,
		"Blob":    []byte{0, 1},
		"Stamp":   now.UTC(),
		"Address": map[string]any{"City": "Dublin"},
		"New":     map[string]any{"Deep": true},
	}
	if !reflect.DeepEqual(data, want) {
		t.Fatalf("got %#v\nwant %#v", data, want)
	}
}

func TestApplyUpdatesRejectsAPathThroughAScalar(t *testing.T) {
	data := map[string]any{"Name": "x"}
	if err := applyUpdates(data, []update.Update{update.ByFieldPath(update.FieldPath{"Name", "First"}, "a")}, time.Now); err == nil {
		t.Fatal("a path through a string was accepted")
	}
}

func TestTransactionUpdateRefusesAKeyItAlreadyWrote(t *testing.T) {
	tx := transaction{written: map[string]bool{}}
	key := record.NewKeyWithID("Cities", "dublin")
	datastoreKey, _, err := getDatastoreKey(key)
	if err != nil {
		t.Fatal(err)
	}
	tx.markWritten(datastoreKey)
	err = tx.Update(context.Background(), key, []update.Update{update.ByFieldName("HasAirport", true)})
	if !errors.Is(err, dal.ErrNotSupported) {
		t.Fatalf("Update after a write = %v, want ErrNotSupported", err)
	}
	if err = tx.Update(context.Background(), key, nil, dal.WithExistsPrecondition()); !errors.Is(err, dal.ErrNotSupported) {
		t.Fatalf("Update with a precondition = %v, want ErrNotSupported", err)
	}
}
