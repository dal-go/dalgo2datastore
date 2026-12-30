package dalgo2datastore

import (
	"errors"
	"reflect"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/stretchr/testify/assert"
)

func TestDalQuery2datastoreQuery_Where(t *testing.T) {
	newQB := func() dal.IQueryBuilder {
		return dal.From(dal.NewRootCollectionRef("Kind1", "")).NewQuery()
	}

	t.Run("where_field_equal", func(t *testing.T) {
		query := newQB().WhereField("field1", dal.Equal, "value1").SelectKeysOnly(reflect.String)
		q, err := dalQuery2datastoreQuery(query)
		assert.NoError(t, err)
		assert.NotNil(t, q)
	})

	t.Run("where_null_conditions", func(t *testing.T) {
		field := dal.Field("nickname")
		active := dal.Field("active").EqualTo(true)
		literal := dal.NewIsNotNullCondition(dal.Constant{Value: "test"})
		for _, tc := range []struct {
			name      string
			condition dal.Condition
			operator  string
		}{
			{"is_null", field.IsNull(), "IS NULL"},
			{"is_not_null", field.IsNotNull(), "IS NOT NULL"},
			{"literal", dal.NewIsNullCondition(dal.Constant{}), "IS NULL"},
			{"pointer", &literal, "IS NOT NULL"},
			{"nil_pointer", (*dal.IsNullCondition)(nil), "nil"},
		} {
			for position, condition := range map[string]dal.Condition{
				"root": tc.condition,
				"and":  dal.NewGroupCondition(dal.And, active, tc.condition),
			} {
				t.Run(tc.name+"/"+position, func(t *testing.T) {
					query := newQB().Where(condition).SelectKeysOnly(reflect.String)
					_, err := dalQuery2datastoreQuery(query)
					assert.ErrorIs(t, err, dal.ErrNotSupported)
					assert.ErrorContains(t, err, tc.operator)
				})
			}
		}

		t.Run("equality_with_nil", func(t *testing.T) {
			query := newQB().Where(active, field.EqualTo(nil)).SelectKeysOnly(reflect.String)
			q, err := dalQuery2datastoreQuery(query)
			assert.NoError(t, err)
			assert.NotNil(t, q)
		})
	})

	t.Run("where_field_in_array", func(t *testing.T) {
		// dal.WhereArrayContainsAny: field IN array => Datastore "in" filter
		query := newQB().WhereArrayContainsAny("tags", []string{"a", "b"}).SelectKeysOnly(reflect.String)
		q, err := dalQuery2datastoreQuery(query)
		assert.NoError(t, err)
		assert.NotNil(t, q)
	})

	t.Run("where_array_contains", func(t *testing.T) {
		// dal.WhereArrayContains: constant IN field => Datastore "=" filter on array property
		query := newQB().WhereArrayContains("tags", "important").SelectKeysOnly(reflect.String)
		q, err := dalQuery2datastoreQuery(query)
		assert.NoError(t, err)
		assert.NotNil(t, q)
	})

	t.Run("unsupported_operator_for_array_right_operand", func(t *testing.T) {
		condition := dal.Comparison{
			Left:     dal.NewFieldRef("tags", ""),
			Operator: dal.Equal,
			Right:    dal.NewArray([]string{"a"}),
		}
		query := newQB().Where(condition).SelectKeysOnly(reflect.String)
		_, err := dalQuery2datastoreQuery(query)
		assert.True(t, errors.Is(err, dal.ErrNotSupported))
	})

	t.Run("unsupported_operator_for_constant_left_operand", func(t *testing.T) {
		condition := dal.Comparison{
			Left:     dal.Constant{Value: "v"},
			Operator: dal.Equal,
			Right:    dal.NewFieldRef("field1", ""),
		}
		query := newQB().Where(condition).SelectKeysOnly(reflect.String)
		_, err := dalQuery2datastoreQuery(query)
		assert.True(t, errors.Is(err, dal.ErrNotSupported))
	})
}
