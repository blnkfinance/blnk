/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package search

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/typesense/typesense-go/typesense/api"
)

var metadataCollections = []string{
	CollectionTransactions,
	CollectionBalances,
	CollectionLedgers,
	CollectionIdentities,
}

func metadataDocument(collection, id, balanceID string, meta map[string]interface{}) map[string]interface{} {
	now := time.Now().UTC()
	switch collection {
	case CollectionLedgers:
		return map[string]interface{}{
			"ledger_id": id, "name": "ledger " + id, "created_at": now, "meta_data": meta,
		}
	case CollectionBalances:
		return map[string]interface{}{
			"balance_id": id, "ledger_id": "general_ledger_id", "currency": "USD",
			"created_at": now, "meta_data": meta,
		}
	case CollectionIdentities:
		return map[string]interface{}{
			"identity_id": id, "first_name": "Meta", "last_name": "Data",
			"created_at": now, "meta_data": meta,
		}
	default:
		return map[string]interface{}{
			"transaction_id": id, "source": balanceID, "destination": balanceID,
			"reference": "ref_" + id, "currency": "USD", "amount": 10.5,
			"precise_amount": "1050", "status": "APPLIED", "created_at": now,
			"meta_data": meta,
		}
	}
}

func seedMetadataBalance(t *testing.T, client *TypesenseClient) string {
	t.Helper()
	id := "bln_meta_" + gofakeit.UUID()
	require.NoError(t, client.HandleNotification(context.Background(), CollectionBalances, map[string]interface{}{
		"balance_id": id, "ledger_id": "general_ledger_id", "currency": "USD", "created_at": time.Now().UTC(),
	}))
	return id
}

func collectionFieldType(t *testing.T, client *TypesenseClient, collection, name string) string {
	t.Helper()
	schema, err := client.Client.Collection(collection).Retrieve(context.Background())
	require.NoError(t, err)
	for _, field := range schema.Fields {
		if field.Name == name {
			return field.Type
		}
	}
	t.Fatalf("collection %s is missing field %s", collection, name)
	return ""
}

func searchByMetaFilter(t *testing.T, client *TypesenseClient, collection, queryBy, filter string) *api.SearchResult {
	t.Helper()
	result, err := client.Search(context.Background(), collection, &api.SearchCollectionParams{
		Q: "*", QueryBy: queryBy, FilterBy: &filter,
	})
	require.NoError(t, err)
	require.NotNil(t, result.Found)
	return result
}

func retrieveMeta(t *testing.T, client *TypesenseClient, collection, id string) map[string]interface{} {
	t.Helper()
	doc, err := client.Client.Collection(collection).Document(id).Retrieve(context.Background())
	require.NoError(t, err)
	meta, ok := doc["meta_data"].(map[string]interface{})
	require.True(t, ok, "document %s in %s should keep object meta_data", id, collection)
	return meta
}

func TestHandleNotification_WholeThenDecimalMetaDataAcrossCollections(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	for _, collection := range metadataCollections {
		t.Run(collection, func(t *testing.T) {
			wholeID := collection[:3] + "_whole_" + gofakeit.UUID()
			decimalID := collection[:3] + "_decimal_" + gofakeit.UUID()
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, wholeID, balanceID, map[string]interface{}{
				"rate_factor": 2,
			})))
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, decimalID, balanceID, map[string]interface{}{
				"rate_factor": 1.1,
			})), "decimal meta_data must index after a whole number for the same key")

			assert.Equal(t, "float", collectionFieldType(t, client, collection, "meta_data.rate_factor"))
			assert.EqualValues(t, 2, retrieveMeta(t, client, collection, wholeID)["rate_factor"])
			assert.EqualValues(t, 1.1, retrieveMeta(t, client, collection, decimalID)["rate_factor"])
		})
	}
}

func TestHandleNotification_NestedAndArrayMetaDataDecimals(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	for _, collection := range metadataCollections {
		t.Run(collection, func(t *testing.T) {
			wholeID := collection[:3] + "_nested_whole_" + gofakeit.UUID()
			decimalID := collection[:3] + "_nested_decimal_" + gofakeit.UUID()
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, wholeID, balanceID, map[string]interface{}{
				"nested": map[string]interface{}{"fee": 3},
				"tags":   []interface{}{1, 2},
			})))
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, decimalID, balanceID, map[string]interface{}{
				"nested": map[string]interface{}{"fee": 0.5},
				"tags":   []interface{}{1.5},
			})))

			assert.Equal(t, "float", collectionFieldType(t, client, collection, "meta_data.nested.fee"))
			assert.Equal(t, "float[]", collectionFieldType(t, client, collection, "meta_data.tags"))
			assert.EqualValues(t, 0.5, retrieveMeta(t, client, collection, decimalID)["nested"].(map[string]interface{})["fee"])
		})
	}
}

func TestHandleNotification_MetaDataUpdateWholeToDecimal(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	for _, collection := range metadataCollections {
		t.Run(collection, func(t *testing.T) {
			id := collection[:3] + "_update_" + gofakeit.UUID()
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, id, balanceID, map[string]interface{}{
				"rate_factor": 2,
			})))
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, id, balanceID, map[string]interface{}{
				"rate_factor": 1.1,
			})), "updating meta_data from a whole number to a decimal must succeed")
			assert.EqualValues(t, 1.1, retrieveMeta(t, client, collection, id)["rate_factor"])
		})
	}
}

func TestHandleNotification_MetaDataNumericFilterKeepsFractions(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	wholeID := "txn_filter_whole_" + gofakeit.UUID()
	decimalID := "txn_filter_decimal_" + gofakeit.UUID()
	require.NoError(t, client.HandleNotification(ctx, CollectionTransactions, metadataDocument(CollectionTransactions, wholeID, balanceID, map[string]interface{}{
		"rate_factor": 2,
	})))
	require.NoError(t, client.HandleNotification(ctx, CollectionTransactions, metadataDocument(CollectionTransactions, decimalID, balanceID, map[string]interface{}{
		"rate_factor": 1.1,
	})))

	gt := searchByMetaFilter(t, client, CollectionTransactions, "transaction_id", "meta_data.rate_factor:>1.05 && meta_data.rate_factor:<1.15")
	require.Equal(t, 1, *gt.Found)
	assert.Equal(t, decimalID, (*(*gt.Hits)[0].Document)["transaction_id"])

	eq := searchByMetaFilter(t, client, CollectionTransactions, "transaction_id", "meta_data.rate_factor:=1.1")
	require.Equal(t, 1, *eq.Found)
	assert.Equal(t, decimalID, (*(*eq.Hits)[0].Document)["transaction_id"])

	whole := searchByMetaFilter(t, client, CollectionTransactions, "transaction_id", "meta_data.rate_factor:=2")
	require.Equal(t, 1, *whole.Found)
	assert.Equal(t, wholeID, (*(*whole.Hits)[0].Document)["transaction_id"])
}

func TestHandleNotification_MetaDataStringBoolAndNullUnchanged(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	for _, collection := range metadataCollections {
		t.Run(collection, func(t *testing.T) {
			id := collection[:3] + "_mixed_" + gofakeit.UUID()
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, id, balanceID, map[string]interface{}{
				"label":  "priority",
				"active": true,
				"note":   nil,
			})))
			meta := retrieveMeta(t, client, collection, id)
			assert.Equal(t, "priority", meta["label"])
			assert.Equal(t, true, meta["active"])
			if note, ok := meta["note"]; ok {
				assert.Nil(t, note)
			}

			queryBy := collectionConfigs[collection].IDField
			byString := searchByMetaFilter(t, client, collection, queryBy, "meta_data.label:=priority")
			assert.Equal(t, 1, *byString.Found)
			byBool := searchByMetaFilter(t, client, collection, queryBy, "meta_data.active:=true")
			assert.Equal(t, 1, *byBool.Found)
		})
	}
}

func TestIndexDocuments_BatchWholeThenDecimalMetaData(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	wholeID := "txn_batch_whole_" + gofakeit.UUID()
	decimalID := "txn_batch_decimal_" + gofakeit.UUID()
	failures, err := client.indexDocuments(ctx, CollectionTransactions, []map[string]interface{}{
		metadataDocument(CollectionTransactions, wholeID, balanceID, map[string]interface{}{"rate_factor": 2}),
	})
	require.NoError(t, err)
	require.Empty(t, failures)

	failures, err = client.indexDocuments(ctx, CollectionTransactions, []map[string]interface{}{
		metadataDocument(CollectionTransactions, decimalID, balanceID, map[string]interface{}{"rate_factor": 1.1}),
	})
	require.NoError(t, err)
	require.Empty(t, failures, "batch reindex path must accept a decimal after a whole number")
	assert.EqualValues(t, 1.1, retrieveMeta(t, client, CollectionTransactions, decimalID)["rate_factor"])
}

func TestHandleBatchNotification_WholeThenDecimalMetaData(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	indexTxn := func(id string, rate interface{}) {
		t.Helper()
		batch := NewIndexBatch("batch_" + id)
		batch.SetPrimary(CollectionTransactions, id, metadataDocument(CollectionTransactions, id, balanceID, map[string]interface{}{
			"rate_factor": rate,
		}))
		require.NoError(t, client.HandleBatchNotification(ctx, batch))
	}

	wholeID := "txn_batch_notify_whole_" + gofakeit.UUID()
	decimalID := "txn_batch_notify_decimal_" + gofakeit.UUID()
	indexTxn(wholeID, 2)
	indexTxn(decimalID, 1.1)
	assert.EqualValues(t, 1.1, retrieveMeta(t, client, CollectionTransactions, decimalID)["rate_factor"])
}

func TestMigrateTypeSenseSchema_MetaDataInt64FieldsBecomeFloat(t *testing.T) {
	client := newTestTypesenseClient(t)
	ctx := context.Background()
	resetCollections(t, client)
	balanceID := seedMetadataBalance(t, client)

	for _, collection := range metadataCollections {
		t.Run(collection, func(t *testing.T) {
			legacyID := collection[:3] + "_legacy_" + gofakeit.UUID()
			legacy := metadataDocument(collection, legacyID, balanceID, map[string]interface{}{
				"rate_factor": 2,
				"tags":        []int{1, 2},
			})
			// Bypass processMetadata so a pre-fix collection can still be
			// simulated after numeric metadata is serialized with a decimal.
			config := collectionConfigs[collection]
			client.convertLargeNumbers(config, legacy)
			client.ensureSchemaFields(config, legacy)
			client.normalizeTimeFields(config, legacy)
			legacy["id"] = legacyID
			_, err := client.Client.Collection(collection).Documents().Upsert(ctx, legacy)
			require.NoError(t, err)

			assert.Equal(t, "int64", collectionFieldType(t, client, collection, "meta_data.rate_factor"))
			assert.Equal(t, "int64[]", collectionFieldType(t, client, collection, "meta_data.tags"))

			require.NoError(t, client.MigrateTypeSenseSchema(ctx, collection))
			assert.Equal(t, "float", collectionFieldType(t, client, collection, "meta_data.rate_factor"))
			assert.Equal(t, "float[]", collectionFieldType(t, client, collection, "meta_data.tags"))

			queryBy := collectionConfigs[collection].IDField
			existing := searchByMetaFilter(t, client, collection, queryBy, "meta_data.rate_factor:=2")
			require.Equal(t, 1, *existing.Found, "existing whole-number values must stay filterable after migration")
			tags := searchByMetaFilter(t, client, collection, queryBy, "meta_data.tags:=1")
			require.Equal(t, 1, *tags.Found)

			decimalID := collection[:3] + "_migrated_decimal_" + gofakeit.UUID()
			require.NoError(t, client.HandleNotification(ctx, collection, metadataDocument(collection, decimalID, balanceID, map[string]interface{}{
				"rate_factor": 1.1,
				"tags":        []interface{}{1.5},
			})))
			assert.EqualValues(t, 1.1, retrieveMeta(t, client, collection, decimalID)["rate_factor"])

			require.NoError(t, client.MigrateTypeSenseSchema(ctx, collection), "re-running migration must be a no-op")
			assert.Equal(t, "float", collectionFieldType(t, client, collection, "meta_data.rate_factor"))
			assert.Equal(t, "float[]", collectionFieldType(t, client, collection, "meta_data.tags"))
		})
	}
}

func TestProcessMetadata_SerializesNumericValuesWithDecimalPoint(t *testing.T) {
	client := &TypesenseClient{}
	data := map[string]interface{}{
		"meta_data": map[string]interface{}{
			"rate_factor": float64(2),
			"count":       int64(7),
			"nested":      map[string]interface{}{"fee": 3},
			"tags":        []interface{}{1, json.Number("2")},
			"label":       "priority",
			"active":      true,
			"note":        nil,
		},
	}
	require.NoError(t, client.processMetadata(data))

	encoded, err := json.Marshal(data["meta_data"])
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"rate_factor":2.0`)
	assert.Contains(t, string(encoded), `"count":7.0`)
	assert.Contains(t, string(encoded), `"fee":3.0`)
	assert.Contains(t, string(encoded), `"tags":[1.0,2.0]`)
	assert.Contains(t, string(encoded), `"label":"priority"`)
	assert.Contains(t, string(encoded), `"active":true`)
	assert.Contains(t, string(encoded), `"note":null`)
}

func TestCoerceMetadataNumbers_AllNumericKinds(t *testing.T) {
	input := map[string]interface{}{
		"f64":     float64(2),
		"f32":     float32(3),
		"i":       int(4),
		"i32":     int32(5),
		"i64":     int64(6),
		"u":       uint(7),
		"u64":     uint64(8),
		"jn":      json.Number("9"),
		"already": json.Number("1.5"),
		"typed":   []int{1, 2},
		"label":   "priority",
		"active":  false,
		"note":    nil,
	}
	encoded, err := json.Marshal(coerceMetadataNumbers(input))
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"f64": 2.0,
		"f32": 3.0,
		"i": 4.0,
		"i32": 5.0,
		"i64": 6.0,
		"u": 7.0,
		"u64": 8.0,
		"jn": 9.0,
		"already": 1.5,
		"typed": [1.0, 2.0],
		"label": "priority",
		"active": false,
		"note": null
	}`, string(encoded))
}
