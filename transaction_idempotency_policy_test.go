package blnk

import (
	"context"
	"math/big"
	"strconv"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryOverdraftPolicy(t *testing.T) {
	for _, tc := range []struct {
		name              string
		allow             bool
		stored, requested float64
		conflict          bool
	}{
		{"same bounded overdraft", false, 15, 15, false},
		{"bounded instead of none", false, 0, 15, true},
		{"negative limit is not unlimited", true, 0, -1, true},
		{"same negative limit", true, -1, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := &model.Transaction{AllowOverdraft: tc.allow, OverdraftLimit: tc.stored, Amount: 1}
			setTransactionMetadata(stored)
			want := stored.Clone()
			want.OverdraftLimit = tc.requested
			diffs, err := new(Blnk).compareStoredTransaction(context.Background(), want, stored, true, "")
			require.NoError(t, err)
			if tc.conflict {
				require.Len(t, diffs, 1)
				assert.Equal(t, "overdraft_limit", diffs[0].Field)
			} else {
				assert.Empty(t, diffs)
			}
		})
	}
}

func TestRetryBoundedOverdraftAfterPosting(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ref := model.GenerateUUIDWithSuffix("idem_limit")
	transfer := func() *model.Transaction {
		txn := f.transfer(ref, true)
		txn.Amount = 1010
		txn.OverdraftLimit = 10
		return txn
	}
	ctx := context.Background()
	first, _, err := f.blnk.QueueTransactionIdempotent(ctx, transfer(), FullIdempotencyAccess)
	require.NoError(t, err)
	retry, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, transfer(), FullIdempotencyAccess)
	require.NoError(t, err)
	require.True(t, replayed)
	assert.Equal(t, first.TransactionID, retry.TransactionID)
	assert.Equal(t, 10.0, retry.OverdraftLimit)
	assert.Equal(t, "-1000", f.balance(t, f.src.BalanceID).String())
}

func TestRetryScheduleFingerprint(t *testing.T) {
	req := &model.BulkTransactionRequest{Transactions: []*model.Transaction{{Reference: "payment", Amount: 4}}}
	req.Transactions[0].ScheduledFor = time.Date(2027, 1, 1, 0, 0, 0, 123456000, time.UTC)
	first := bulkFingerprint(req, bulkIdempotencyRequests(req))
	req.Transactions[0].ScheduledFor = req.Transactions[0].ScheduledFor.Add(123 * time.Nanosecond)
	require.Equal(t, first, bulkFingerprint(req, bulkIdempotencyRequests(req)))
	req.Transactions[0].ScheduledFor = req.Transactions[0].ScheduledFor.Add(time.Hour)
	require.NotEqual(t, first, bulkFingerprint(req, bulkIdempotencyRequests(req)))
}

func TestRetryScheduledPayment(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	when := time.Now().UTC().Add(3 * time.Hour).Truncate(time.Second).Add(987654987 * time.Nanosecond)
	for _, name := range []string{"transfer", "split"} {
		t.Run(name, func(t *testing.T) {
			ref := model.GenerateUUIDWithSuffix("idem_schedule")
			makeRequest := func(at time.Time) *model.Transaction {
				txn := f.transfer(ref, false)
				if name == "split" {
					txn = f.split(ref, false, "@other_"+ref)
				}
				txn.ScheduledFor = at
				return txn
			}
			first, _, err := f.blnk.QueueTransactionIdempotent(ctx, makeRequest(when), FullIdempotencyAccess)
			require.NoError(t, err)
			require.Equal(t, StatusScheduled, first.Status)
			id := first.TransactionID
			if name == "split" {
				id = first.Destinations[0].TransactionID
			}
			stored, err := f.ds.GetTransaction(ctx, id)
			require.NoError(t, err)
			assert.True(t, when.Round(time.Microsecond).Equal(stored.ScheduledFor), "scheduled time lost on read: %v", stored.ScheduledFor)
			byRef, err := f.ds.GetTransactionByRef(ctx, stored.Reference)
			require.NoError(t, err)
			assert.True(t, byRef.ScheduledFor.Equal(stored.ScheduledFor))
			same, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, makeRequest(when.In(time.FixedZone("offset", 3600))), FullIdempotencyAccess)
			require.NoError(t, err)
			require.True(t, replayed)
			assert.Equal(t, first.TransactionID, same.TransactionID)
			assert.Equal(t, StatusScheduled, same.Status)
			assert.Equal(t, first.MetaData["QUEUED_PARENT_TRANSACTION"], same.MetaData["QUEUED_PARENT_TRANSACTION"])
			assert.True(t, same.ScheduledFor.Equal(stored.ScheduledFor))
			for _, changed := range []time.Time{when.Add(time.Hour), {}} {
				_, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, makeRequest(changed), FullIdempotencyAccess)
				assert.False(t, replayed)
				field := "scheduled_for"
				if name == "split" {
					field = "legs[0].scheduled_for"
				}
				requireIdempotencyConflict(t, err, field)
			}
		})
	}
}

func TestRetryEffectiveDateAtPostgresPrecision(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	for _, ns := range []int{987654987, 123456500, 123457500, 999999999} {
		date := time.Date(2025, 1, 1, 0, 0, 0, ns, time.UTC)
		ref := model.GenerateUUIDWithSuffix("idem_date")
		post := func() (*model.Transaction, bool, error) {
			txn := f.transfer(ref, true)
			txn.EffectiveDate = &date
			return f.blnk.QueueTransactionIdempotent(context.Background(), txn, FullIdempotencyAccess)
		}
		first, _, err := post()
		require.NoError(t, err)
		second, replayed, err := post()
		if assert.NoError(t, err) && assert.True(t, replayed) {
			assert.Equal(t, first.TransactionID, second.TransactionID)
		}
	}
}

func TestRetrySplitCannotDropPaidLeg(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	other := "@other_" + model.GenerateUUIDWithSuffix("idem")
	ref := model.GenerateUUIDWithSuffix("idem_split")
	_, _, err := f.blnk.QueueTransactionIdempotent(ctx, f.split(ref, true, other), FullIdempotencyAccess)
	require.NoError(t, err)
	// The original paid 6 and 4. Retrying with 0 and 4 must check both legs.
	changed := f.split(ref, true, other)
	changed.Amount = 4
	changed.Destinations[0].Distribution = "0%"
	_, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, changed, FullIdempotencyAccess)
	assert.False(t, replayed)
	requireIdempotencyConflict(t, err, "legs[0].precise_amount")
}

func TestRetryBulkSplitWithRoundedFirstLeg(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	other := "@other_" + model.GenerateUUIDWithSuffix("idem")
	ref := model.GenerateUUIDWithSuffix("idem_split")
	post := func() (*model.BulkTransactionResult, bool, error) {
		txn := f.split(ref, true, other)
		txn.Amount = 0.01
		txn.Destinations[0].Distribution = "10%"
		req := &model.BulkTransactionRequest{SkipQueue: true, Atomic: true, Transactions: []*model.Transaction{txn}}
		return f.blnk.CreateBulkTransactionsIdempotent(ctx, req, FullIdempotencyAccess)
	}
	first, _, err := post()
	require.NoError(t, err)
	second, replayed, err := post()
	require.NoError(t, err)
	assert.True(t, replayed)
	assert.Equal(t, first.BatchID, second.BatchID)
	assert.Equal(t, "99999", f.balance(t, f.src.BalanceID).String())
}

func TestRetryRejectedAtomicBatch(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	prefix := model.GenerateUUIDWithSuffix("idem_failed")
	first, _, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, false, false), FullIdempotencyAccess)
	require.NoError(t, err)
	_, err = f.blnk.RejectTransaction(ctx, &model.Transaction{
		TransactionID:     model.GenerateUUIDWithSuffix("txn"),
		Source:            f.src.BalanceID,
		Destination:       f.dst.BalanceID,
		Reference:         prefix + "_1_q",
		Amount:            10,
		Precision:         100,
		Currency:          "USD",
		ParentTransaction: first.BatchID,
		MetaData:          map[string]interface{}{"QUEUED_PARENT_TRANSACTION": first.BatchID},
	}, "insufficient funds")
	require.NoError(t, err)
	perItem := f.bulk(prefix, false, false)
	perItem.Atomic = false
	for _, item := range perItem.Transactions {
		item.Atomic = true
	}
	for _, req := range []*model.BulkTransactionRequest{f.bulk(prefix, false, false), f.bulk(prefix, false, true), perItem} {
		retry, _, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, req, FullIdempotencyAccess)
		assert.ErrorIs(t, err, ErrAtomicBatchFailed)
		require.NotNil(t, retry)
		assert.Equal(t, first.BatchID, retry.BatchID)
		assert.Equal(t, "failed", retry.Status)
	}
}

func TestRetryQueuedBatchCannotChangeAtomicity(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	for _, atomic := range []bool{true, false} {
		prefix := model.GenerateUUIDWithSuffix("idem_atomic")
		post := func(flag bool) error {
			req := f.bulk(prefix, false, false)
			req.Atomic = flag
			_, _, err := f.blnk.CreateBulkTransactionsIdempotent(context.Background(), req, FullIdempotencyAccess)
			return err
		}
		require.NoError(t, post(atomic))
		requireIdempotencyConflict(t, post(!atomic), "transactions[0].atomic")
	}
}

func TestRetryRejectedBatchLookupFailure(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	ctx := context.Background()
	ds.On("BatchHasRejectedTransaction", ctx, "bulk_failed").Return(false, context.DeadlineExceeded).Once()
	result, replayed, err := b.replayBulk(ctx, &model.BulkTransactionRequest{Atomic: true}, "bulk_failed")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.False(t, replayed)
	assert.Nil(t, result)
}

func TestRetryAfterLineageAllocation(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		ctx := context.Background()
		b, ds := newCoreTestBlnk(t)
		src := lineageCreditDestination(t, b)
		_, dst := newBalancePair(t, ds)
		deposit, err := b.QueueTransaction(ctx, &model.Transaction{
			Reference: model.GenerateUUIDWithSuffix("deposit"), Source: "@world", Destination: src.BalanceID,
			Amount: 50, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
			MetaData: map[string]interface{}{LineageProviderKey: "provider"},
		})
		require.NoError(t, err)
		credit, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
		require.NoError(t, err)
		require.NotNil(t, credit)
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *credit))
		require.NoError(t, ds.MarkOutboxCompleted(ctx, credit.ID))
		ref := model.GenerateUUIDWithSuffix("idem_lineage")
		post := func(metadata map[string]interface{}) (*model.Transaction, bool, error) {
			return b.QueueTransactionIdempotent(ctx, &model.Transaction{
				Reference: ref, Source: src.BalanceID, Destination: dst.BalanceID,
				Amount: 10, Precision: 100, Currency: "USD", SkipQueue: true, Inflight: inflight, MetaData: metadata,
			}, FullIdempotencyAccess)
		}
		first, _, err := post(nil)
		require.NoError(t, err)
		entry, err := ds.GetOutboxByTransactionID(ctx, first.TransactionID)
		require.NoError(t, err)
		require.NotNil(t, entry)
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
		require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
		retry, replayed, err := post(nil)
		require.NoError(t, err)
		require.True(t, replayed)
		require.Equal(t, first.TransactionID, retry.TransactionID)
		require.Contains(t, retry.MetaData, LineageFundAllocation)
		_, _, err = post(map[string]interface{}{LineageFundAllocation: "different"})
		requireIdempotencyConflict(t, err, "meta_data."+LineageFundAllocation)
		_, _, err = post(map[string]interface{}{LineageProviderKey: "different"})
		requireIdempotencyConflict(t, err, "meta_data."+LineageProviderKey)
		after, err := ds.GetBalanceByIDLite(dst.BalanceID)
		require.NoError(t, err)
		if inflight {
			assert.Equal(t, "1000", after.InflightCreditBalance.String())
		} else {
			assert.Equal(t, "1000", after.CreditBalance.String())
		}
	}
}

func TestRetrySplitCannotOmitPaidLegAfterZeroShare(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	ref := model.GenerateUUIDWithSuffix("idem_sparse")
	original := f.split(ref, true, "@other_"+ref)
	original.Destinations = append(original.Destinations[:1],
		model.Distribution{Identifier: "@zero_" + ref, Distribution: "0%"},
		model.Distribution{Identifier: "@other_" + ref, Distribution: "left"})
	_, _, err := f.blnk.QueueTransactionIdempotent(ctx, original, FullIdempotencyAccess)
	require.NoError(t, err)
	changed := f.split(ref, true, "@other_"+ref)
	changed.Amount = 6
	changed.Destinations = []model.Distribution{{Identifier: f.dst.BalanceID, Distribution: "100%"}}
	_, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, changed, FullIdempotencyAccess)
	assert.False(t, replayed)
	requireIdempotencyConflict(t, err, "sources/destinations")
}

func TestRetrySplitCreatorIncludesUnownedLeg(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	ctx := context.Background()
	req := &model.Transaction{Reference: "split", Precision: 100, Currency: "USD", Amount: 10, Source: "src",
		Destinations: []model.Distribution{{Identifier: "dst1", Distribution: "40%"}, {Identifier: "dst2", Distribution: "left"}}}
	want := req.Clone()
	setTransactionMetadata(want)
	legs, err := want.SplitTransactionPrecise(ctx)
	require.NoError(t, err)
	existing := make(map[string]struct{})
	legRef := func(i int) string { return "split_" + strconv.Itoa(i+1) }
	for i, leg := range legs {
		row := leg.Clone()
		if i == 1 {
			row.MetaData[idempotencyOwnerKey] = "creator"
		}
		row.Reference = legRef(i)
		existing[row.Reference] = struct{}{}
		ds.On("GetTransactionByRef", ctx, row.Reference).Return(*row, nil).Once()
		ds.On("GetTransaction", ctx, row.TransactionID).Return(row, nil).Once()
	}
	match, ok, err := b.matchSplitLegs(ctx, req, want, legs, existing, legRef, true, false)
	require.NoError(t, err)
	require.True(t, ok)
	_, replayed, err := resolveReferenceMatch(req.Reference, match, IdempotencyAccess{Owner: "creator"})
	require.False(t, replayed)
	require.True(t, IsDuplicateReferenceError(err))
}

func TestAsyncBulkClonesMovementBeforeReturning(t *testing.T) {
	item := &model.Transaction{Source: "src", Precision: 100, PreciseAmount: big.NewInt(1000),
		Destinations: []model.Distribution{{Identifier: "first", Distribution: "60%"}, {Identifier: "second", Distribution: "left"}}}
	background := cloneTransactions([]*model.Transaction{item})[0]
	// The caller can reuse its request once the async batch is accepted.
	item.PreciseAmount.SetInt64(2000)
	item.Destinations[1].Identifier = "different"
	legs, err := background.SplitTransactionPrecise(context.Background())
	require.NoError(t, err)
	require.Len(t, legs, 2)
	assert.Equal(t, "600", legs[0].PreciseAmount.String())
	assert.Equal(t, "400", legs[1].PreciseAmount.String())
	assert.Equal(t, "second", legs[1].Destination)
	assert.Empty(t, item.Destinations[0].TransactionID, "the worker must not write results into the caller's request")
}

func TestRetryCannotDoublePostSplitWithOnlyLateLeg(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	for _, bulk := range []bool{false, true} {
		ref := model.GenerateUUIDWithSuffix("idem_late")
		makeTxn := func(short bool) *model.Transaction {
			txn := f.transfer(ref, true)
			txn.Destination = ""
			txn.Destinations = []model.Distribution{{Identifier: f.dst.BalanceID, Distribution: "100%"}}
			if !short {
				txn.Destinations = append([]model.Distribution{{Identifier: "@a_" + ref, Distribution: "0%"}, {Identifier: "@b_" + ref, Distribution: "0%"}}, txn.Destinations...)
			}
			return txn
		}
		post := func(short bool) error {
			if bulk {
				_, _, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, &model.BulkTransactionRequest{Transactions: []*model.Transaction{makeTxn(short)}, SkipQueue: true}, FullIdempotencyAccess)
				return err
			}
			_, _, err := f.blnk.QueueTransactionIdempotent(ctx, makeTxn(short), FullIdempotencyAccess)
			return err
		}
		require.NoError(t, post(false))
		before := f.balance(t, f.dst.BalanceID)
		if bulk {
			// Exercise durable lookup after the short-lived claim expires.
			key := bulkIdempotencyClaimKey([]*model.Transaction{makeTxn(false)})
			require.NoError(t, f.blnk.redis.Del(ctx, key).Err())
		}
		err := post(true)
		requireIdempotencyConflict(t, err)
		assert.Equal(t, before, f.balance(t, f.dst.BalanceID), "the earlier split already paid its only nonzero leg")
	}
}

func TestRetryItemAtomicFlag(t *testing.T) {
	req := &model.BulkTransactionRequest{Transactions: []*model.Transaction{{Amount: 1, Reference: "item"}}}
	first := bulkFingerprint(req, bulkIdempotencyRequests(req))
	req.Transactions[0].Atomic = true
	require.NotEqual(t, first, bulkFingerprint(req, bulkIdempotencyRequests(req)))
}

func TestRetryAllocationEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		entry     *model.LineageOutbox
		want      string
		wantError bool
	}{
		{"no worker", nil, "stored", false},
		{"credit", &model.LineageOutbox{LineageType: model.LineageTypeCredit}, "stored", false},
		{"saved input", &model.LineageOutbox{LineageType: model.LineageTypeDebit, Payload: []byte(`{"requested_allocation":"input"}`)}, "input", false},
		{"legacy pending", &model.LineageOutbox{LineageType: model.LineageTypeBoth, Payload: []byte("{}")}, "stored", false},
		{"legacy completed", &model.LineageOutbox{LineageType: model.LineageTypeDebit, Status: model.OutboxStatusCompleted, Payload: []byte("{}")}, "none", false},
		{"invalid", &model.LineageOutbox{LineageType: model.LineageTypeDebit, Payload: []byte("{")}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			ctx := context.Background()
			ds.On("GetOutboxByTransactionID", ctx, "txn").Return(tc.entry, nil).Once()
			got, err := b.originalFundAllocation(ctx, "txn", "stored", "none")
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestBulkRetryCannotCountTheSamePaymentTwice(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	prefix := model.GenerateUUIDWithSuffix("idem_duplicate")
	_, _, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, false), FullIdempotencyAccess)
	require.NoError(t, err)
	paid := f.balance(t, f.dst.BalanceID)
	retry := f.bulk(prefix, true, false)
	retry.Transactions[1] = retry.Transactions[0].Clone()
	result, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, retry, FullIdempotencyAccess)
	require.Error(t, err)
	require.True(t, IsDuplicateReferenceError(err))
	assert.Nil(t, result)
	assert.False(t, replayed)
	assert.Equal(t, paid, f.balance(t, f.dst.BalanceID))
}

func TestBulkDuplicateRejectedBeforeFirstDebit(t *testing.T) {
	for _, access := range []IdempotencyAccess{FullIdempotencyAccess, {Owner: "write_only"}} {
		f := newIdempotencyFixture(t, nil)
		ctx := context.Background()
		before := f.balance(t, f.dst.BalanceID)
		batch := f.bulk(model.GenerateUUIDWithSuffix("idem_duplicate"), true, false)
		batch.Atomic = false
		batch.Transactions[1].Reference = batch.Transactions[0].Reference
		_, _, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, batch, access)
		require.Error(t, err)
		assert.Equal(t, before, f.balance(t, f.dst.BalanceID))
		require.True(t, IsDuplicateReferenceError(err))
	}
}
