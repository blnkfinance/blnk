package blnk

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Fail Redis only after the real datasource has committed the accepted row.
// This distinguishes durable acceptance from an admission or insert failure.
type queuePersistenceFailureDatasource struct {
	database.IDataSource
	afterSave func(*model.Transaction)
}

func (d *queuePersistenceFailureDatasource) RecordTransaction(ctx context.Context, txn *model.Transaction) (*model.Transaction, error) {
	saved, err := d.IDataSource.RecordTransaction(ctx, txn)
	if err == nil && saved.Status == StatusQueued {
		d.afterSave(saved)
	}
	return saved, err
}

func isolatePersistenceFailureQueue(t *testing.T, b *Blnk) *miniredis.Miniredis {
	t.Helper()
	server := miniredis.RunT(t)
	options := asynq.RedisClientOpt{Addr: server.Addr()}
	client := asynq.NewClient(options)
	inspector := asynq.NewInspector(options)
	previous := b.queue
	b.queue = &Queue{Client: client, Inspector: inspector, config: b.Config()}
	_ = previous.Inspector.Close()
	t.Cleanup(func() {
		_ = client.Close()
		_ = inspector.Close()
	})
	return server
}

func requireNoPersistenceQueueTasks(t *testing.T, b *Blnk) {
	t.Helper()
	tasks, err := b.queue.Inspector.ListPendingTasks(b.Config().Queue.TransactionQueue + "_1")
	if err != nil {
		require.ErrorIs(t, err, asynq.ErrQueueNotFound)
		return
	}
	require.Empty(t, tasks, "no transaction task may reach Redis during the injected outage")
}

func queuedPersistenceChild(t *testing.T, ds database.IDataSource, parentID string, count int) *model.Transaction {
	t.Helper()
	var got int
	var id string
	err := ds.(*database.Datasource).Conn.QueryRowContext(context.Background(),
		"SELECT COUNT(*), COALESCE(MIN(transaction_id), '') FROM blnk.transactions WHERE parent_transaction = $1", parentID).
		Scan(&got, &id)
	require.NoError(t, err)
	require.Equal(t, count, got, "fresh SQL counts must expose duplicate postings or compensations")
	if count == 0 {
		return nil
	}
	child, err := ds.GetTransaction(context.Background(), id)
	require.NoError(t, err)
	return child
}

func requirePersistenceRecoveryEligibility(t *testing.T, ds database.IDataSource, original *model.Transaction, want bool) {
	t.Helper()
	ctx := context.Background()
	stored, err := ds.GetTransaction(ctx, original.TransactionID)
	require.NoError(t, err)
	require.Equal(t, StatusQueued, stored.Status)
	require.Equal(t, original.Reference, stored.Reference)
	// Exercise the durable eligibility lookup for this original only. Other
	// packages deliberately persist malformed legacy rows in the shared DB;
	// their hydration is unrelated to recovery of this accepted payment.
	hasChild, err := ds.QueuedTransactionHasChild(ctx, stored.TransactionID)
	require.NoError(t, err)
	require.Equal(t, !want, hasChild, "a saved QUEUED original needs recovery exactly until its terminal child exists")
}

func TestQueuePersistenceEnqueueFailureRecoversExactlyOnce(t *testing.T) {
	for _, coalescing := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalescing=%t", coalescing), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			funding, source := newBalancePair(t, ds)
			_, destination := newBalancePair(t, ds)
			b.Config().Transaction.EnableCoalescing = coalescing
			b.Config().Transaction.EnableQueuedChecks = true
			server := isolatePersistenceFailureQueue(t, b)
			saves := 0
			b.datasource = &queuePersistenceFailureDatasource{IDataSource: ds, afterSave: func(saved *model.Transaction) {
				saves++
				queuedPersistenceChild(t, ds, saved.TransactionID, 0)
				server.SetError("ERR injected enqueue outage after durable save")
			}}
			recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
			accepted, err := b.QueueTransaction(ctx, &model.Transaction{
				Source: source.BalanceID, Destination: destination.BalanceID, Amount: 40,
				Precision: 100, Currency: "USD", Reference: model.GenerateUUIDWithSuffix("enqueue_failure"),
			})
			require.NoError(t, err, "a failed enqueue must preserve the durable acceptance contract")
			require.Equal(t, 1, saves)
			server.SetError("")
			requireNoPersistenceQueueTasks(t, b)
			original, err := ds.GetTransaction(ctx, accepted.TransactionID)
			require.NoError(t, err)
			require.Equal(t, StatusQueued, original.Status)
			require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
			require.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
			reserved, err := ds.GetBalanceByID(source.BalanceID, nil, true)
			require.NoError(t, err)
			require.Equal(t, "4000", reserved.QueuedDebitBalance.String())
			requirePersistenceRecoveryEligibility(t, ds, original, true)

			processor := NewQueuedTransactionRecoveryProcessor(b)
			require.NoError(t, processor.processStuckTransaction(ctx, original.Clone()))
			first := queuedPersistenceChild(t, ds, original.TransactionID, 1)
			require.Equal(t, StatusApplied, first.Status)
			require.Equal(t, original.Reference+"_q", first.Reference)
			require.NoError(t, processor.processStuckTransaction(ctx, original.Clone()), "a repeated recovery must reuse the first outcome")
			replayed, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(original, original.Reference), false)
			require.NoError(t, err, "a delayed worker delivery must reuse recovery's outcome")
			require.Equal(t, first.Reference, replayed.Reference)
			require.Equal(t, original.TransactionID, replayed.ParentTransaction)
			require.Equal(t, first.TransactionID, queuedPersistenceChild(t, ds, original.TransactionID, 1).TransactionID)
			require.Equal(t, "6000", balanceOf(t, ds, source.BalanceID))
			require.Equal(t, "4000", balanceOf(t, ds, destination.BalanceID))
			reserved, err = ds.GetBalanceByID(source.BalanceID, nil, true)
			require.NoError(t, err)
			require.Zero(t, reserved.QueuedDebitBalance.Sign(), "recovery consumes the queued reservation exactly once")
			requirePersistenceRecoveryEligibility(t, ds, original, false)
		})
	}
}

func TestQueuePersistenceAtomicRegistrationFailurePreservesRollback(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			funding, source := newBalancePair(t, ds)
			server := isolatePersistenceFailureQueue(t, b)
			client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
			previous := b.redis
			b.redis = client
			t.Cleanup(func() { _ = previous.Close(); _ = client.Close() })
			batchID := model.GenerateUUIDWithSuffix("bulk")
			require.NoError(t, b.trackQueuedAtomicBatch(ctx, batchID, 3))
			var originals []*model.Transaction
			var destinations []string
			saves := 0
			b.datasource = &queuePersistenceFailureDatasource{IDataSource: ds, afterSave: func(saved *model.Transaction) {
				saves++
				require.Equal(t, batchID, saved.MetaData["QUEUED_PARENT_TRANSACTION"])
				server.SetError("ERR injected registration and enqueue outage after durable save")
			}}
			recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
			for _, amount := range []float64{40, 120, 10} {
				_, destination := newBalancePair(t, ds)
				destinations = append(destinations, destination.BalanceID)
				accepted, err := b.QueueTransaction(ctx, &model.Transaction{
					ParentTransaction: batchID, Source: source.BalanceID, Destination: destination.BalanceID,
					Amount: amount, Precision: 100, Currency: "USD", Atomic: true, Inflight: inflight,
					Reference: model.GenerateUUIDWithSuffix("registration_failure"),
				})
				require.NoError(t, err)
				server.SetError("")
				original, err := ds.GetTransaction(ctx, accepted.TransactionID)
				require.NoError(t, err)
				restoreTransactionFlagsFromMetadata(original)
				require.True(t, original.Atomic)
				require.Equal(t, inflight, original.Inflight)
				require.Equal(t, batchID, original.MetaData["QUEUED_PARENT_TRANSACTION"])
				originals = append(originals, original)
			}
			require.Equal(t, 3, saves)
			require.False(t, server.Exists(atomicBatchPendingKey(batchID)), "none of the three tasks could register in Redis")
			progress, err := client.HGetAll(ctx, atomicBatchProgressKey(batchID)).Result()
			require.NoError(t, err)
			require.Equal(t, map[string]string{"size": "3"}, progress, "the durable grouping must work despite absent registration counts")
			requireNoPersistenceQueueTasks(t, b)
			processor := NewQueuedTransactionRecoveryProcessor(b)
			requirePersistenceRecoveryEligibility(t, ds, originals[0], true)
			require.NoError(t, processor.processStuckTransaction(ctx, originals[0].Clone()))
			posted := queuedPersistenceChild(t, ds, originals[0].TransactionID, 1)
			if inflight {
				require.Equal(t, StatusInflight, posted.Status)
			} else {
				require.Equal(t, StatusApplied, posted.Status)
			}
			// Recovery discovers insufficient funds. A subsequent worker rejection
			// must find and undo the recovered leg using the durable batch ID.
			err = processor.processStuckTransaction(ctx, originals[1].Clone())
			require.ErrorContains(t, err, "insufficient funds")
			queuedPersistenceChild(t, ds, originals[1].TransactionID, 0)
			rejection := createQueueCopy(originals[1], originals[1].Reference)
			require.NoError(t, b.WithQueuedAtomicBatch(ctx, rejection, func(failed bool) error {
				require.False(t, failed)
				_, err := b.RejectTransaction(ctx, rejection, "insufficient funds")
				return err
			}))
			require.NoError(t, client.Del(ctx, atomicBatchFailedKey(batchID), atomicBatchReportedKey(batchID)).Err())
			require.NoError(t, processor.processStuckTransaction(ctx, originals[2].Clone()), "a lost Redis marker must not allow the last accepted leg to post")
			require.NoError(t, processor.processStuckTransaction(ctx, originals[2].Clone()))
			require.Equal(t, StatusRejected, queuedPersistenceChild(t, ds, originals[1].TransactionID, 1).Status)
			require.Equal(t, StatusRejected, queuedPersistenceChild(t, ds, originals[2].TransactionID, 1).Status)
			queuedPersistenceChild(t, ds, originals[0].TransactionID, 1)
			queuedPersistenceChild(t, ds, posted.TransactionID, 1)
			balance, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "10000", balance.Balance.String())
			require.Zero(t, balance.InflightDebitBalance.Sign())
			for _, id := range destinations {
				balance, err := ds.GetBalanceByIDLite(id)
				require.NoError(t, err)
				require.Zero(t, balance.Balance.Sign())
				require.Zero(t, balance.InflightCreditBalance.Sign())
			}
			for _, original := range originals {
				requirePersistenceRecoveryEligibility(t, ds, original, false)
			}
		})
	}
}

func TestQueuePersistenceAdmissionFailureDoesNotSave(t *testing.T) {
	for _, failure := range []string{"backpressure", "canceled request"} {
		t.Run(failure, func(t *testing.T) {
			cfg := &config.Configuration{Queue: config.QueueConfig{EnableBackpressure: true, BackpressureCheckInterval: time.Minute}}
			ds := new(mocks.MockDataSource)
			ds.Test(t)
			b := &Blnk{datasource: ds, config: cfg, queue: &Queue{config: cfg, bpCheckedAt: time.Now()}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			want := error(ErrQueueBackpressure)
			if failure == "backpressure" {
				b.queue.bpReject = true
			} else {
				cancel()
				want = context.Canceled
			}
			accepted, err := b.QueueTransaction(ctx, &model.Transaction{
				Source: "source", Destination: "destination", Amount: 40, Precision: 100, Currency: "USD", Reference: "never-saved",
			})
			require.ErrorIs(t, err, want)
			require.Nil(t, accepted)
			require.Empty(t, ds.Calls, "failed admission must perform no datasource calls, including persistence")
		})
	}
}
