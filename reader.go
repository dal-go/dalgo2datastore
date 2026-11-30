package dalgo2datastore

import (
	"errors"
	"fmt"

	"cloud.google.com/go/datastore"
	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"google.golang.org/api/iterator"
)

var _ dal.Reader = (*datastoreReader)(nil)

type datastoreReader struct {
	i        int // iteration
	query    dal.Query
	client   *datastore.Client
	iterator *datastore.Iterator
}

func (d *datastoreReader) Close() error {
	return d.client.Close()
}

func (d *datastoreReader) Next() (rec record.Record, err error) {
	if limit := d.query.Limit(); limit > 0 && d.i >= limit {
		return nil, dal.ErrNoMoreRecords
	}

	switch query := d.query.(type) {
	case dal.StructuredQuery:
		rec = query.IntoRecord()
		if rec == nil {
			from := query.From()
			// Projected and aggregated records carry map data by dalgo's contract.
			rec = record.NewRecordWithIncompleteKey(from.Base().Name(), query.IDKind(), map[string]any{})
		}
		rec.SetError(nil)
		data := rec.Data()
		if rd, ok := data.(dal.DataWrapper); ok {
			data = rd.Data()
		}
		var key *datastore.Key
		if key, err = d.iterator.Next(datastoreDst(data)); err != nil {
			if errors.Is(err, iterator.Done) {
				// The bare sentinel: some readers (dalgo's local aggregation)
				// compare it with ==, not errors.Is.
				err = dal.ErrNoMoreRecords
			}
			return rec, err
		}
		k := rec.Key()
		if k.ID, err = idFromDatastoreKey(key, k.IDKind); err != nil {
			return rec, err
		}
		// Columns were validated when the query was built.
		projection, _ := projectionOf(query.Columns())
		projection.apply(data)
		d.i++
	default:
		err = fmt.Errorf("%w: %T", dal.ErrNotSupported, d.query)
	}
	return
}

func (d *datastoreReader) Cursor() (string, error) {
	cursor, err := d.iterator.Cursor()
	if err != nil {
		return "", err
	}
	return cursor.String(), nil
}
