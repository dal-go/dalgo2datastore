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
		// Columns were validated when the query was built.
		projection, _ := projectionOf(query.Columns())
		rec = query.IntoRecord()
		if rec == nil {
			from := query.From()
			// Projected records carry map data by dalgo's contract. A query
			// with no columns and no IntoRecord is keys-only: no data.
			var data any
			if projection != nil {
				data = map[string]any{}
			}
			rec = record.NewRecordWithIncompleteKey(from.Base().Name(), query.IDKind(), data)
		}
		rec.SetError(nil)
		data := rec.Data()
		if rd, ok := data.(dal.DataWrapper); ok {
			data = rd.Data()
		}
		var key *datastore.Key
		key, err = d.iterator.Next(datastoreDst(data))
		if errors.Is(err, iterator.Done) {
			// The bare sentinel: some readers (dalgo's local aggregation)
			// compare it with ==, not errors.Is.
			return rec, dal.ErrNoMoreRecords
		}
		// Project whatever was loaded, also when the load returned an error
		// (a field mismatch still fills the other fields), so a caller that
		// tolerates the error never sees an unselected property.
		if projectErr := projection.apply(data); projectErr != nil {
			return nil, projectErr
		}
		if err != nil {
			return rec, err
		}
		k := rec.Key()
		if k.ID, err = idFromDatastoreKey(key, k.IDKind); err != nil {
			return rec, err
		}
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
