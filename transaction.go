package dalgo2datastore

import (
	"context"
	"fmt"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
	"github.com/strongo/log"
)

func (db database) RunReadonlyTransaction(ctx context.Context, f dal.ROTxWorker, options ...dal.TransactionOption) error {
	_, err := db.runInTransaction(ctx, append(options, dal.TxWithReadonly()), func(tx transaction) error {
		return f(ctx, tx)
	})
	if err != nil {
		return err
	}
	return nil
}

func (db database) RunReadwriteTransaction(ctx context.Context, f dal.RWTxWorker, options ...dal.TransactionOption) error {
	_, err := db.runInTransaction(ctx, options, func(tx transaction) error {
		return f(ctx, tx)
	})
	return err
}

func (db database) runInTransaction(c context.Context, opts []dal.TransactionOption, f func(tx transaction) error) (cmt *datastore.Commit, err error) {
	var tx transaction
	tx.db = db
	tx.QueryExecutor = db
	tx.dalgoTxOptions = dal.NewTransactionOptions(opts...)
	var dsTxOptions []datastore.TransactionOption
	//tx.datastoreTxOptions.XG = tx.dalgoTxOptions.IsCrossGroup()
	if tx.dalgoTxOptions.IsReadonly() {
		dsTxOptions = append(dsTxOptions, datastore.ReadOnly)
	}
	if tx.dalgoTxOptions.IsCrossGroup() {
		dsTxOptions = append(dsTxOptions, datastore.MaxAttempts(tx.dalgoTxOptions.Attempts()))
	}
	cmt, err = db.client.RunInTransaction(c, func(datastoreTx *datastore.Transaction) error {
		tx.datastoreTx = datastoreTx
		tx.written = map[string]bool{} // reset for each attempt
		if err := f(tx); err != nil {
			return err
		}
		//if _, err := datastoreTx.Commit(); err != nil {
		//	return err
		//}
		return nil
	}, dsTxOptions...)
	// tx.Insert/tx.InsertMulti buffer their NewInsert mutations locally (see
	// datastore_insert.go); Datastore only performs the write, and can only
	// reject a duplicate key, when the transaction commits. So a duplicate-key
	// AlreadyExists status surfaces here, from RunInTransaction's own return,
	// rather than from the Insert call that queued the failing mutation.
	return cmt, wrapIfAlreadyExists(err)
}

var _ dal.Transaction = (*transaction)(nil)
var _ dal.ReadwriteTransaction = (*transaction)(nil)

type transaction struct {
	db             database
	dalgoTxOptions dal.TransactionOptions
	datastoreTx    *datastore.Transaction
	// written holds the keys this transaction has queued a write for. A
	// Datastore transaction's reads do not see its own buffered writes, so an
	// Update of such a key would apply its changes to the stale entity and
	// discard the earlier write; Update refuses it instead.
	written map[string]bool
	dal.QueryExecutor
}

// markWritten records that the transaction queued a write for key.
func (tx transaction) markWritten(key *datastore.Key) {
	if tx.written != nil && key != nil {
		tx.written[key.String()] = true
	}
}

func (tx transaction) InsertMulti(ctx context.Context, records []record.Record, opts ...dal.InsertOption) error {
	for i, record := range records {
		if err := tx.Insert(ctx, record, opts...); err != nil {
			return fmt.Errorf("failed to insert record %d out of %d: %w", i+1, len(records), err)
		}
	}
	return nil
}

// ID returns empty string as datastore doesn't support long-lasting transactions
func (tx transaction) ID() string {
	return ""
}

// Update reads the entity, applies the updates to it and writes it back, all
// within the Datastore transaction, so the read and the write are atomic.
// Values are stored as given (an int stays an integer); update.DeleteField
// removes a field and update.ServerTimestamp stores the current time.
// Unindexed properties, at any depth, stay unindexed. Preconditions are
// refused rather than ignored, and so is an Update of a key this transaction
// has already written: Datastore reads would not see that write.
func (tx transaction) Update(_ context.Context, key *record.Key, updates []update.Update, preconditions ...dal.Precondition) error {
	if len(preconditions) > 0 {
		return fmt.Errorf("%w: update preconditions are not implemented for datastore", dal.ErrNotSupported)
	}
	datastoreKey, isIncomplete, err := getDatastoreKey(key)
	if err != nil {
		return err
	}
	if isIncomplete {
		return fmt.Errorf("transaction.Update() requires a complete key, got: %v", key)
	}
	if tx.written[datastoreKey.String()] {
		return fmt.Errorf("%w: a datastore transaction cannot update %s after writing it, since its reads do not see its own writes",
			dal.ErrNotSupported, key2str(datastoreKey))
	}
	data := map[string]any{}
	entity := mapEntity{m: &data, noIndex: map[string]bool{}}
	if err = tx.datastoreTx.Get(datastoreKey, entity); err != nil {
		return handleGetByKeyError(key, err)
	}
	if err = applyUpdates(data, updates, time.Now); err != nil {
		return fmt.Errorf("failed to apply updates to %s: %w", key2str(datastoreKey), err)
	}
	if _, err = tx.datastoreTx.Put(datastoreKey, entity); err != nil {
		return fmt.Errorf("failed to update %s: %w", key2str(datastoreKey), err)
	}
	tx.markWritten(datastoreKey)
	return nil
}

func (tx transaction) UpdateRecord(ctx context.Context, record record.Record, updates []update.Update, preconditions ...dal.Precondition) error {
	return tx.Update(ctx, record.Key(), updates, preconditions...)
}

// UpdateMulti applies the same updates to each key, in the transaction.
func (tx transaction) UpdateMulti(ctx context.Context, keys []*record.Key, updates []update.Update, preconditions ...dal.Precondition) error {
	for i, key := range keys {
		if err := tx.Update(ctx, key, updates, preconditions...); err != nil {
			return fmt.Errorf("failed to update record %d out of %d: %w", i+1, len(keys), err)
		}
	}
	return nil
}

func (tx transaction) Options() dal.TransactionOptions {
	return tx.dalgoTxOptions
}

func (tx transaction) Set(ctx context.Context, record record.Record) error {
	data := record.Data()
	log.Debugf(ctx, "data: %+v", data)
	if data == nil {
		panic("record.Data() == nil")
	}
	if key, isIncomplete, err := getDatastoreKey(record.Key()); err != nil {
		return err
	} else if isIncomplete {
		return fmt.Errorf("transaction.Set() requires a complete key, got: %v", record.Key())
	} else if tx.written[key.String()] {
		// A buffered write in this transaction (an Update, say) would
		// overwrite a direct Put at commit, so put through the transaction.
		if _, err = tx.datastoreTx.Put(key, datastoreDst(data)); err != nil {
			return fmt.Errorf("failed to update %s: %w", key2str(key), err)
		}
	} else if _, err = Put(ctx, tx.db.client, key, datastoreDst(data)); err != nil {
		return fmt.Errorf("failed to update %s: %w", key2str(key), err)
	} else {
		tx.markWritten(key)
	}
	return nil
}

func (tx transaction) SetMultiOld(ctx context.Context, records []record.Record) (err error) { // TODO: Rename to PutMulti?

	keys := make([]*datastore.Key, len(records))
	values := make([]any, len(records))

	insertedIndexes := make([]int, 0, len(records))

	for i, record := range records {
		if record == nil {
			panic(fmt.Sprintf("records[%v] is nil: %v", i, record))
		}
		isIncomplete := false
		if keys[i], isIncomplete, err = getDatastoreKey(record.Key()); err != nil {
			return
		} else if isIncomplete {
			insertedIndexes = append(insertedIndexes, i)
		}
		if values[i] = record.Data(); values[i] == nil {
			return fmt.Errorf("records[%d].Data() == nil", i)
		}
	}

	// logKeys(ctx, "database.SetMulti", keys)

	if keys, err = PutMulti(ctx, tx.db.client, keys, values); err != nil {
		switch err := err.(type) {
		case datastore.MultiError:
			if len(err) == len(records) {
				for i, e := range err {
					if err != nil {
						records[i].SetError(e)
					}
				}
				return nil
			}
		}
		return
	}

	for _, i := range insertedIndexes {
		setRecordID(keys[i], records[i])
		//records[i].SetData(values[i]) // it seems useless but covers case when .Data() returned newly created object without storing inside record
	}
	return
}

//func (t transaction) Update(ctx context.Context, key *record.Key, updates []dal.Update, preconditions ...dal.Precondition) error {
//	//TODO implement me
//	panic("implement me")
//}
//
//func (t transaction) SetMulti(c context.Context, keys []*record.Key, updates []dal.Update, preconditions ...dal.Precondition) error {
//	//TODO implement me
//	panic("implement me")
//}
//
//func (t transaction) Select(ctx context.Context, query dal.Select) (dal.Reader, error) {
//	panic("implement me")
//}

//func (t transaction) Insert(ctx context.Context, record record.Record, opts ...dal.InsertOption) error {
//	options := dal.NewInsertOptions(opts...)
//	idGenerator := options.IDGenerator()
//	key := record.Key()
//	if key.ID == nil {
//		key.ID = idGenerator(ctx, record)
//	}
//	dr := t.dtb.doc(key)
//	data := record.Data()
//	return t.tx.Create(dr, data)
//}
//
//func (t transaction) Upsert(_ context.Context, record record.Record) error {
//	dr := t.dtb.doc(record.Key())
//	return t.tx.Set(dr, record.Data())
//}
//
//func (t transaction) Get(_ context.Context, record record.Record) error {
//	key := record.Key()
//	docRef := t.dtb.doc(key)
//	docSnapshot, err := t.tx.Get(docRef)
//	return docSnapshotToRecord(err, docSnapshot, record, func(ds *firestore.DocumentSnapshot, p any) error {
//		return ds.DataTo(p)
//	})
//}
//
//func (t transaction) Set(ctx context.Context, record record.Record) error {
//	dr := t.dtb.doc(record.Key())
//	return t.tx.Set(dr, record.Data())
//}
//
//func (t transaction) Delete(ctx context.Context, key *record.Key) error {
//	dr := t.dtb.doc(key)
//	return t.tx.Delete(dr)
//}
//
//func (t transaction) GetMulti(ctx context.Context, records []record.Record) error {
//	dr := make([]*firestore.DocumentRef, len(records))
//	for i, r := range records {
//		dr[i] = t.dtb.doc(r.Key())
//	}
//	ds, err := t.tx.GetAll(dr)
//	if err != nil {
//		return err
//	}
//	for i, d := range ds {
//		err = docSnapshotToRecord(nil, d, records[i], func(ds *firestore.DocumentSnapshot, p any) error {
//			return ds.DataTo(p)
//		})
//		if err != nil {
//			return err
//		}
//	}
//	return nil
//}
//
//func (t transaction) SetMulti(ctx context.Context, records []record.Record) error {
//	for _, record := range records { // TODO: can we do this in parallel?
//		doc := t.dtb.doc(record.Key())
//		_, err := doc.Set(ctx, record.Data())
//		if err != nil {
//			record.SetError(err)
//			return err
//		}
//	}
//	return nil
//}
//
//func (t transaction) DeleteMulti(_ context.Context, keys []*record.Key) error {
//	for _, k := range keys {
//		dr := t.dtb.doc(k)
//		if err := t.tx.Delete(dr); err != nil {
//			return fmt.Errorf("failed to delete record: %w", err)
//		}
//	}
//	return nil
//}
