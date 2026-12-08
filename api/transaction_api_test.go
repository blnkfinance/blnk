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
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/blnkfinance/blnk"
	model2 "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	redis_db "github.com/blnkfinance/blnk/internal/redis-db"
	"github.com/blnkfinance/blnk/internal/request"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"

	"github.com/blnkfinance/blnk/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pollForTransactionStatus polls for a transaction until it reaches the expected status or a timeout occurs.
func pollForTransactionStatus(ctx context.Context, ds database.IDataSource, transactionRef string, expectedStatus string, pollInterval time.Duration, timeoutDuration time.Duration) (*model.Transaction, error) {
	timeoutCtx, cancel := context.WithTimeout(ctx, timeoutDuration)
	defer cancel()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-timeoutCtx.Done():
			return nil, fmt.Errorf("timed out waiting for transaction ref %s to reach status %s: %w", transactionRef, expectedStatus, timeoutCtx.Err())
		case <-ticker.C:
			txn, err := ds.GetTransactionByRef(timeoutCtx, transactionRef) // Use timeoutCtx for the DB call as well
			if err != nil {
				// If the error is that the transaction is not found, we should continue polling.
				// For other errors, the outer timeout will eventually catch persistent issues.
				continue
			}
			// If err is nil, txn is a valid model.Transaction struct.
			if txn.Status == expectedStatus {
				return &txn, nil // Return a pointer to the transaction
			}
		}
	}
}

// Helper for Asynq logger to use t.Logf
type testLogger struct {
	t *testing.T
}

func newTestLogger(t *testing.T) *testLogger {
	return &testLogger{t: t}
}

func (tl *testLogger) Debug(args ...interface{}) {
	tl.t.Logf("ASYNQ_DEBUG: %s", fmt.Sprint(args...))
}

func (tl *testLogger) Info(args ...interface{}) {
	tl.t.Logf("ASYNQ_INFO: %s", fmt.Sprint(args...))
}

func (tl *testLogger) Warn(args ...interface{}) {
	tl.t.Logf("ASYNQ_WARN: %s", fmt.Sprint(args...))
}

func (tl *testLogger) Error(args ...interface{}) {
	tl.t.Logf("ASYNQ_ERROR: %s", fmt.Sprint(args...))
}

func (tl *testLogger) Fatal(args ...interface{}) {
	tl.t.Logf("ASYNQ_FATAL: %s", fmt.Sprint(args...)) // t.Fatalf would exit test
}

// StartTestAsynqWorker sets up and starts an Asynq server for testing purposes.
// It takes the testing object, configuration, Blnk instance, and the specific transaction queue name.
// It returns a cleanup function that should be deferred by the caller to shut down the server.
func StartTestAsynqWorker(t *testing.T, cnf *config.Configuration, blnkInstance *blnk.Blnk, transactionQueueName string) func() {
	redisOption, err := redis_db.ParseRedisURL(cnf.Redis.Dns, cnf.Redis.SkipTLSVerify)
	require.NoError(t, err, "Failed to parse Redis URL for Asynq")

	queues := make(map[string]int)
	queues[transactionQueueName] = 1 // Concurrency for the transaction queue

	srv := asynq.NewServer(
		asynq.RedisClientOpt{
			Addr:      redisOption.Addr,
			Password:  redisOption.Password,
			DB:        redisOption.DB,
			TLSConfig: redisOption.TLSConfig,
		},
		asynq.Config{
			Concurrency: 1, // Overall server concurrency
			Queues:      queues,
			Logger:      newTestLogger(t),
		},
	)

	mux := asynq.NewServeMux()

	// Define transaction processing handler
	processTransactionHandler := func(ctx context.Context, task *asynq.Task) error {
		var txn model.Transaction
		if err := json.Unmarshal(task.Payload(), &txn); err != nil {
			t.Logf("TEST_WORKER: Error unmarshalling transaction: %v", err)
			return fmt.Errorf("failed to unmarshal transaction: %w", err)
		}

		t.Logf("TEST_WORKER: Picked up transaction %s (Ref: %s) for processing.", txn.TransactionID, txn.Reference)
		processedTxn, err := blnkInstance.RecordTransaction(ctx, &txn) // Use blnkInstance from the outer scope
		if err != nil {
			t.Logf("TEST_WORKER: Error recording transaction %s (Ref: %s): %v", txn.TransactionID, txn.Reference, err)
			if strings.Contains(strings.ToLower(err.Error()), "insufficient funds") || strings.Contains(strings.ToLower(err.Error()), "transaction exceeds overdraft limit") {
				_, rejectErr := blnkInstance.RejectTransaction(ctx, &txn, err.Error())
				if rejectErr != nil {
					t.Logf("TEST_WORKER: Error rejecting transaction %s after processing error: %v", txn.TransactionID, rejectErr)
					return fmt.Errorf("processing error: %v, rejection error: %w", err, rejectErr)
				}
				t.Logf("TEST_WORKER: Rejected transaction %s (Ref: %s) due to: %v", txn.TransactionID, txn.Reference, err)
				return nil // Assuming rejection is a final state for this test handler.
			}
			return err // Allow Asynq to retry for other errors
		}
		t.Logf("TEST_WORKER: Successfully processed transaction %s (Ref: %s), new ID: %s, new Ref: %s, Status: %s", txn.TransactionID, txn.Reference, processedTxn.TransactionID, processedTxn.Reference, processedTxn.Status)
		return nil
	}

	mux.HandleFunc(transactionQueueName, processTransactionHandler)

	go func() {
		t.Logf("TEST_WORKER: Starting Asynq server, listening on queue: %s", transactionQueueName)
		if err := srv.Run(mux); err != nil {
			t.Errorf("TEST_WORKER: Asynq server Run() error: %v", err)
		}
	}()

	return func() {
		t.Log("TEST_WORKER: Shutting down Asynq server...")
		srv.Shutdown()
		t.Log("TEST_WORKER: Asynq server shut down.")
	}
}

func TestRecordTransaction(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}

	// Create ledger and balances for testing
	newLedger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	if err != nil {
		t.Fatalf("Failed to create ledger: %v", err)
	}

	newSourceBalance, err := b.CreateBalance(context.Background(), model.Balance{LedgerID: newLedger.LedgerID, Currency: "NGN"})
	if err != nil {
		t.Fatalf("Failed to create source balance: %v", err)
	}

	newDestinationBalance, err := b.CreateBalance(context.Background(), model.Balance{LedgerID: newLedger.LedgerID, Currency: "NGN"})
	if err != nil {
		t.Fatalf("Failed to create destination balance: %v", err)
	}

	tests := []struct {
		name         string
		payload      model2.RecordTransaction
		expectedCode int
		wantErr      bool
	}{
		{
			name: "Valid Transaction",
			payload: model2.RecordTransaction{
				Amount:      922337203.6854,
				Precision:   10000000000,
				Reference:   model.GenerateUUIDWithSuffix("ref"),
				Description: "For fees",
				Currency:    "NGN",
				Source:      newSourceBalance.BalanceID,
				Destination: newDestinationBalance.BalanceID,
			},
			expectedCode: http.StatusCreated,
			wantErr:      false,
		},
		{
			name: "Valid Transaction With precision 100",
			payload: model2.RecordTransaction{
				Amount:      100.68,
				Precision:   100,
				Reference:   model.GenerateUUIDWithSuffix("ref"),
				Description: "For fees",
				Currency:    "NGN",
				Source:      newSourceBalance.BalanceID,
				Destination: newDestinationBalance.BalanceID,
			},
			expectedCode: http.StatusCreated,
			wantErr:      false,
		},
		{
			name: "Missing Amount",
			payload: model2.RecordTransaction{
				Reference:   "ref_001adcfgf",
				Description: "For fees",
				Currency:    "NGN",
				Source:      newSourceBalance.BalanceID,
				Destination: newDestinationBalance.BalanceID,
			},
			expectedCode: http.StatusBadRequest,
			wantErr:      false,
		},
		{
			name: "Missing Reference",
			payload: model2.RecordTransaction{
				Amount:      750,
				Description: "For fees",
				Currency:    "NGN",
				Source:      newSourceBalance.BalanceID,
				Destination: newDestinationBalance.BalanceID,
			},
			expectedCode: http.StatusBadRequest,
			wantErr:      false,
		},
		{
			name: "Missing Currency",
			payload: model2.RecordTransaction{
				Amount:      750,
				Reference:   "ref_001adcfgf",
				Description: "For fees",
				Source:      newSourceBalance.BalanceID,
				Destination: newDestinationBalance.BalanceID,
			},
			expectedCode: http.StatusBadRequest,
			wantErr:      false,
		},
		{
			name: "Missing Source",
			payload: model2.RecordTransaction{
				Amount:      750,
				Reference:   "ref_001adcfgf",
				Description: "For fees",
				Currency:    "NGN",
				Destination: newDestinationBalance.BalanceID,
			},
			expectedCode: http.StatusBadRequest,
			wantErr:      false,
		},
		{
			name: "Missing Destination",
			payload: model2.RecordTransaction{
				Amount:      750,
				Reference:   "ref_001adcfgf",
				Description: "For fees",
				Currency:    "NGN",
				Source:      newSourceBalance.BalanceID,
			},
			expectedCode: http.StatusBadRequest,
			wantErr:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payloadBytes, _ := request.ToJsonReq(&tt.payload)
			var response model.Transaction
			testRequest := TestRequest{
				Payload:  payloadBytes,
				Response: &response,
				Method:   "POST",
				Route:    "/transactions",
				Auth:     "",
				Router:   router,
			}

			resp, err := SetUpTestRequest(testRequest)
			if (err != nil) != tt.wantErr {
				t.Errorf("SetUpTestRequest() error = %v, wantErr %v", err, tt.wantErr)
			}
			assert.Equal(t, tt.expectedCode, resp.Code)

			if !tt.wantErr && tt.expectedCode == http.StatusCreated {
				assert.Equal(t, tt.payload.Amount, response.Amount)
				assert.Equal(t, model.ApplyPrecision(&model.Transaction{
					Amount:    tt.payload.Amount,
					Precision: tt.payload.Precision,
				}).String(), response.PreciseAmount.String())
				assert.Equal(t, tt.payload.Reference, response.Reference)
				assert.Equal(t, tt.payload.Description, response.Description)
				assert.Equal(t, tt.payload.Currency, response.Currency)
				assert.Equal(t, tt.payload.Source, response.Source)
				assert.Equal(t, tt.payload.Destination, response.Destination)
				assert.Equal(t, "QUEUED", response.Status)
			}
		})
	}
}

func TestRecordTransactionPrecisionValidation(t *testing.T) {
	t.Run("accepts integer precision", func(t *testing.T) {
		router, b, err := setupRouter()
		if err != nil {
			t.Fatalf("Failed to setup router: %v", err)
		}

		ctx := context.Background()
		ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
		require.NoError(t, err)

		sourceBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
		require.NoError(t, err)
		destBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
		require.NoError(t, err)

		validPayload := model2.RecordTransaction{
			Amount:      95.42,
			Precision:   100,
			Reference:   "precision_valid_" + gofakeit.UUID(),
			Description: "Valid integer precision",
			Currency:    "USD",
			Source:      sourceBalance.BalanceID,
			Destination: destBalance.BalanceID,
		}

		payloadBytes, _ := request.ToJsonReq(&validPayload)
		var response model.Transaction
		testRequest := TestRequest{
			Payload:  payloadBytes,
			Response: &response,
			Method:   "POST",
			Route:    "/transactions",
			Auth:     "",
			Router:   router,
		}

		resp, reqErr := SetUpTestRequest(testRequest)
		require.NoError(t, reqErr)
		assert.Equal(t, http.StatusCreated, resp.Code)
		assert.Equal(t, validPayload.Precision, response.Precision)
		assert.Equal(t, "QUEUED", response.Status)
	})

	t.Run("rejects fractional precision and preserves balances", func(t *testing.T) {
		router, b, err := setupRouter()
		if err != nil {
			t.Fatalf("Failed to setup router: %v", err)
		}

		ctx := context.Background()
		ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
		require.NoError(t, err)

		sourceBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
		require.NoError(t, err)
		destBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
		require.NoError(t, err)

		sourceBefore, err := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
		require.NoError(t, err)
		destBefore, err := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)
		require.NoError(t, err)

		ref := "precision_invalid_" + gofakeit.UUID()
		invalidPayload := model2.RecordTransaction{
			Amount:      150.32,
			Precision:   10.5,
			Reference:   ref,
			Description: "Invalid fractional precision",
			Currency:    "USD",
			Source:      sourceBalance.BalanceID,
			Destination: destBalance.BalanceID,
		}

		payloadBytes, _ := request.ToJsonReq(&invalidPayload)
		response := map[string]interface{}{}
		testRequest := TestRequest{
			Payload:  payloadBytes,
			Response: &response,
			Method:   "POST",
			Route:    "/transactions",
			Auth:     "",
			Router:   router,
		}

		resp, reqErr := SetUpTestRequest(testRequest)
		require.NoError(t, reqErr)
		assert.Equal(t, http.StatusBadRequest, resp.Code)
		assert.Equal(t, "precision: precision must be an integer value.", response["errors"])

		sourceAfter, err := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
		require.NoError(t, err)
		destAfter, err := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)
		require.NoError(t, err)

		assert.Equal(t, sourceBefore.Balance.String(), sourceAfter.Balance.String(), "source balance should remain unchanged")
		assert.Equal(t, sourceBefore.InflightBalance.String(), sourceAfter.InflightBalance.String(), "source inflight balance should remain unchanged")
		assert.Equal(t, destBefore.Balance.String(), destAfter.Balance.String(), "destination balance should remain unchanged")
		assert.Equal(t, destBefore.InflightBalance.String(), destAfter.InflightBalance.String(), "destination inflight balance should remain unchanged")

		_, txnErr := b.GetTransactionByRef(ctx, ref)
		assert.Error(t, txnErr, "transaction with fractional precision should not be persisted")
	})
}

// TestInflightCommitRejectsNonPositivePreciseAmount asserts the inflight
// commit/void handler rejects an explicit non-positive precise_amount before any
// processing, so a zero/negative partial commit can never be applied.
func TestInflightCommitRejectsNonPositivePreciseAmount(t *testing.T) {
	cases := []struct {
		name          string
		status        string
		preciseAmount *big.Int
	}{
		{"commit negative precise_amount", "commit", big.NewInt(-100)},
		{"commit zero precise_amount", "commit", big.NewInt(0)},
		{"void negative precise_amount", "void", big.NewInt(-100)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			router, _, err := setupRouter()
			if err != nil {
				t.Fatalf("Failed to setup router: %v", err)
			}

			payload := model2.InflightUpdate{
				Status:        tc.status,
				PreciseAmount: tc.preciseAmount,
			}
			payloadBytes, _ := request.ToJsonReq(&payload)
			response := map[string]interface{}{}
			resp, reqErr := SetUpTestRequest(TestRequest{
				Payload:  payloadBytes,
				Response: &response,
				Method:   "PUT",
				Route:    "/transactions/inflight/" + model.GenerateUUIDWithSuffix("txn"),
				Auth:     "",
				Router:   router,
			})
			require.NoError(t, reqErr)
			assert.Equal(t, http.StatusBadRequest, resp.Code)
			bodyBytes, _ := json.Marshal(response)
			assert.Contains(t, string(bodyBytes), "precise_amount must be positive")
		})
	}
}

func TestRecordTransactionWithExitingRef(t *testing.T) {
	router, b, _ := setupRouter()
	newLedger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	if err != nil {
		return
	}

	newSourceBalance, err := b.CreateBalance(context.Background(), model.Balance{LedgerID: newLedger.LedgerID, Currency: "NGN"})
	if err != nil {
		t.Error(err)
		return
	}

	newDestinationBalance, err := b.CreateBalance(context.Background(), model.Balance{LedgerID: newLedger.LedgerID, Currency: "NGN"})
	if err != nil {
		t.Error(err)
		return
	}
	validPayload := model2.RecordTransaction{
		Amount:      10000,
		Reference:   gofakeit.UUID(),
		Description: "test",
		Currency:    "NGN",
		Destination: newDestinationBalance.BalanceID,
		Source:      newSourceBalance.BalanceID,
	}
	payloadBytes, _ := request.ToJsonReq(&validPayload)
	var response model.Transaction
	testRequest := TestRequest{
		Payload:  payloadBytes,
		Response: &response,
		Method:   "POST",
		Route:    "/transactions",
		Auth:     "",
		Router:   router,
	}
	resp, err := SetUpTestRequest(testRequest)
	if err != nil {
		t.Error(err)
		return
	}

	assert.Equal(t, http.StatusCreated, resp.Code)
	assert.Equal(t, response.Currency, validPayload.Currency)
	assert.Equal(t, response.Status, "QUEUED")
}

func TestInflightTransaction_Commit_API(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}

	cnf, err := config.Fetch()
	if err != nil {
		t.Fatalf("Failed to fetch config: %v", err)
	}

	// Determine the actual queue name the worker should listen to
	// Assuming NumberOfQueues is 1 (default), the queue index will be 1.
	actualTransactionQueueName := fmt.Sprintf("%s_%d", cnf.Queue.TransactionQueue, 1)
	cleanupWorker := StartTestAsynqWorker(t, cnf, b, actualTransactionQueueName)
	defer cleanupWorker()

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	assert.NoError(t, err)

	sourceBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	assert.NoError(t, err)
	destBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	assert.NoError(t, err)

	// 1. Create Inflight Transaction
	inflightPayload := model2.RecordTransaction{
		Amount:         100.50,
		Precision:      100,
		Reference:      "inflight_commit_" + gofakeit.UUID(),
		Description:    "Inflight for API commit test",
		Currency:       "USD",
		Source:         sourceBalance.BalanceID,
		Destination:    destBalance.BalanceID,
		AllowOverDraft: true,
		Inflight:       true,
		SkipQueue:      false,
	}
	payloadBytes, _ := request.ToJsonReq(&inflightPayload)
	var inflightTxResponse model.Transaction

	testReqInflight := TestRequest{
		Payload:  payloadBytes,
		Response: &inflightTxResponse,
		Method:   "POST",
		Route:    "/transactions",
		Auth:     "",
		Router:   router,
	}

	respInflight, errInflight := SetUpTestRequest(testReqInflight)
	assert.NoError(t, errInflight)
	assert.Equal(t, http.StatusCreated, respInflight.Code)
	assert.Equal(t, "QUEUED", inflightTxResponse.Status)
	assert.True(t, inflightTxResponse.Inflight)

	ds, err := database.NewDataSource(cnf)
	assert.NoError(t, err)
	committedTxn, err := pollForTransactionStatus(ctx, ds, inflightTxResponse.Reference+"_q", "INFLIGHT", 1*time.Second, 10*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "INFLIGHT", committedTxn.Status)

	// 2. Verify Initial Balances (Inflight)
	sbAfterInflight, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterInflight, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)

	expectedInflightDebit := model.ApplyPrecision(&model.Transaction{Amount: inflightPayload.Amount, Precision: inflightPayload.Precision})
	expectedInflightCredit := model.ApplyPrecision(&model.Transaction{Amount: inflightPayload.Amount, Precision: inflightPayload.Precision})

	assert.Equal(t, int64(0), sbAfterInflight.Balance.Int64(), "Source balance should be 0 before commit")
	assert.Equal(t, expectedInflightDebit.Neg(expectedInflightDebit).String(), sbAfterInflight.InflightBalance.String(), "Source inflight balance incorrect")
	assert.Equal(t, int64(0), dbAfterInflight.Balance.Int64(), "Destination balance should be 0 before commit")
	assert.Equal(t, expectedInflightCredit.String(), dbAfterInflight.InflightBalance.String(), "Destination inflight balance incorrect")

	// 3. Commit Transaction
	commitPayload := model2.InflightUpdate{
		Status:        "commit",
		PreciseAmount: inflightTxResponse.PreciseAmount,
		SkipQueue:     true,
	}
	commitPayloadBytes, _ := request.ToJsonReq(&commitPayload)
	var commitTxResponse model.Transaction

	testReqCommit := TestRequest{
		Payload:  commitPayloadBytes,
		Response: &commitTxResponse,
		Method:   "PUT",
		Route:    "/transactions/inflight/" + inflightTxResponse.TransactionID,
		Auth:     "",
		Router:   router,
	}

	respCommit, errCommit := SetUpTestRequest(testReqCommit)
	assert.NoError(t, errCommit)
	assert.Equal(t, http.StatusOK, respCommit.Code)
	assert.Equal(t, "APPLIED", commitTxResponse.Status)
	assert.Equal(t, inflightTxResponse.PreciseAmount.String(), commitTxResponse.PreciseAmount.String())

	ds, err = database.NewDataSource(cnf)
	if err != nil {
		t.Fatalf("Failed to create datasource: %v", err)
	}

	committedTxn, err = pollForTransactionStatus(ctx, ds, commitTxResponse.Reference, "APPLIED", 1*time.Second, 10*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "APPLIED", committedTxn.Status)
	// 4. Verify Final Balances (Committed)
	sbAfterCommit, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterCommit, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)
	assert.Equal(t, expectedInflightDebit.String(), sbAfterCommit.Balance.String(), "Source balance incorrect after commit")
	assert.Equal(t, int64(0), sbAfterCommit.InflightBalance.Int64(), "Source inflight balance should be 0 after commit")
	assert.Equal(t, expectedInflightCredit.String(), dbAfterCommit.Balance.String(), "Destination balance incorrect after commit")
	assert.Equal(t, int64(0), dbAfterCommit.InflightBalance.Int64(), "Destination inflight balance should be 0 after commit")
}

func TestInflightTransaction_Commit_WithMetaData_API(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}
	cnf, err := config.Fetch()
	assert.NoError(t, err)

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	assert.NoError(t, err)
	sourceBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	assert.NoError(t, err)
	destBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	assert.NoError(t, err)

	inflightPayload := model2.RecordTransaction{
		Amount:         4,
		Precision:      100,
		Reference:      "inflight_meta_" + gofakeit.UUID(),
		Description:    "Inflight hold with metadata",
		Currency:       "USD",
		Source:         sourceBalance.BalanceID,
		Destination:    destBalance.BalanceID,
		AllowOverDraft: true,
		Inflight:       true,
		SkipQueue:      true,
		MetaData:       map[string]interface{}{"type": "deposit"},
	}
	payloadBytes, _ := request.ToJsonReq(&inflightPayload)
	var hold model.Transaction
	resp, err := SetUpTestRequest(TestRequest{
		Payload: payloadBytes, Response: &hold, Method: "POST", Route: "/transactions", Router: router,
	})
	assert.NoError(t, err)
	assert.Equal(t, http.StatusCreated, resp.Code)
	assert.Equal(t, "INFLIGHT", hold.Status)

	commitPayload := model2.InflightUpdate{
		Status:    "commit",
		Amount:    4,
		SkipQueue: true,
		MetaData:  map[string]interface{}{"settled_at": "2026-12-01T00:00:00Z"},
	}
	commitBytes, _ := request.ToJsonReq(&commitPayload)
	var committed model.Transaction
	resp, err = SetUpTestRequest(TestRequest{
		Payload: commitBytes, Response: &committed, Method: "PUT",
		Route: "/transactions/inflight/" + hold.TransactionID, Router: router,
	})
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.Code)
	assert.Equal(t, "deposit", committed.MetaData["type"])
	assert.Equal(t, "2026-12-01T00:00:00Z", committed.MetaData["settled_at"])

	ds, err := database.NewDataSource(cnf)
	assert.NoError(t, err)
	child, err := pollForTransactionStatus(ctx, ds, committed.Reference, "APPLIED", 500*time.Millisecond, 10*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "deposit", child.MetaData["type"], "inherited from the hold")
	assert.Equal(t, "2026-12-01T00:00:00Z", child.MetaData["settled_at"], "from the commit request")
}

func TestInflightTransaction_Void_API(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	assert.NoError(t, err)

	sourceBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "EUR"})
	assert.NoError(t, err)
	destBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "EUR"})
	assert.NoError(t, err)

	// 1. Create Inflight Transaction
	inflightPayload := model2.RecordTransaction{
		Amount:         250.75,
		Precision:      100,
		Reference:      "inflight_void_" + gofakeit.UUID(),
		Description:    "Inflight for API void test",
		Currency:       "EUR",
		Source:         sourceBalance.BalanceID,
		Destination:    destBalance.BalanceID,
		AllowOverDraft: true,
		Inflight:       true,
		SkipQueue:      true, // To process it synchronously as inflight
	}
	payloadBytes, _ := request.ToJsonReq(&inflightPayload)
	var inflightTxResponse model.Transaction

	testReqInflight := TestRequest{
		Payload:  payloadBytes,
		Response: &inflightTxResponse,
		Method:   "POST",
		Route:    "/transactions",
		Auth:     "",
		Router:   router,
	}

	respInflight, errInflight := SetUpTestRequest(testReqInflight)
	assert.NoError(t, errInflight)
	assert.Equal(t, http.StatusCreated, respInflight.Code)
	assert.Equal(t, "INFLIGHT", inflightTxResponse.Status)
	assert.True(t, inflightTxResponse.Inflight)

	// 2. Verify Initial Balances (Inflight)
	sbAfterInflight, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterInflight, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)

	expectedInflightDebit := model.ApplyPrecision(&model.Transaction{Amount: inflightPayload.Amount, Precision: inflightPayload.Precision})
	expectedInflightCredit := model.ApplyPrecision(&model.Transaction{Amount: inflightPayload.Amount, Precision: inflightPayload.Precision})

	assert.Equal(t, int64(0), sbAfterInflight.Balance.Int64(), "Source balance should be 0 before void")
	assert.Equal(t, expectedInflightDebit.Neg(expectedInflightDebit).String(), sbAfterInflight.InflightBalance.String(), "Source inflight balance incorrect")
	assert.Equal(t, int64(0), dbAfterInflight.Balance.Int64(), "Destination balance should be 0 before void")
	assert.Equal(t, expectedInflightCredit.String(), dbAfterInflight.InflightBalance.String(), "Destination inflight balance incorrect")

	// 3. Void Transaction
	voidPayload := model2.InflightUpdate{
		Status:    "void",
		SkipQueue: true,
		// Amount is not strictly needed for void, but API might expect it or use precise_amount from original txn
	}
	voidPayloadBytes, _ := request.ToJsonReq(&voidPayload)
	var voidTxResponse model.Transaction

	testReqVoid := TestRequest{
		Payload:  voidPayloadBytes,
		Response: &voidTxResponse,
		Method:   "PUT",
		Route:    "/transactions/inflight/" + inflightTxResponse.TransactionID,
		Auth:     "",
		Router:   router,
	}

	respVoid, errVoid := SetUpTestRequest(testReqVoid)
	assert.NoError(t, errVoid)
	assert.Equal(t, http.StatusOK, respVoid.Code)
	assert.Equal(t, "VOID", voidTxResponse.Status)
	// The voided transaction amount should reflect the remaining inflight amount that was voided
	assert.Equal(t, inflightTxResponse.PreciseAmount.String(), voidTxResponse.PreciseAmount.String())

	// 4. Verify Final Balances (Voided)
	sbAfterVoid, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterVoid, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)
	assert.Equal(t, int64(0), sbAfterVoid.Balance.Int64(), "Source balance should be 0 after void")
	assert.Equal(t, int64(0), sbAfterVoid.InflightBalance.Int64(), "Source inflight balance should be 0 after void")
	assert.Equal(t, int64(0), dbAfterVoid.Balance.Int64(), "Destination balance should be 0 after void")
	assert.Equal(t, int64(0), dbAfterVoid.InflightBalance.Int64(), "Destination inflight balance should be 0 after void")
}

func TestInflightTransaction_Commit_WithAmount_API(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}

	cnf, err := config.Fetch()
	if err != nil {
		t.Fatalf("Failed to fetch config: %v", err)
	}
	// Determine the actual queue name the worker should listen to
	// Assuming NumberOfQueues is 1 (default), the queue index will be 1.
	actualTransactionQueueName := fmt.Sprintf("%s_%d", cnf.Queue.TransactionQueue, 1)
	cleanupWorker := StartTestAsynqWorker(t, cnf, b, actualTransactionQueueName)
	defer cleanupWorker()

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	assert.NoError(t, err)

	sourceBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "CAD"})
	assert.NoError(t, err)
	destBalance, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "CAD"})
	assert.NoError(t, err)

	// 1. Create Inflight Transaction
	originalAmount := 300.50 // Changed to include decimals
	inflightPayload := model2.RecordTransaction{
		Amount:         originalAmount,
		Precision:      100,
		Reference:      "inflight_partial_commit_" + gofakeit.UUID(),
		Description:    "Inflight for API partial commit test",
		Currency:       "CAD",
		Source:         sourceBalance.BalanceID,
		Destination:    destBalance.BalanceID,
		AllowOverDraft: true,
		Inflight:       true,
		SkipQueue:      false,
	}
	payloadBytes, _ := request.ToJsonReq(&inflightPayload)
	var inflightTxResponse model.Transaction

	testReqInflight := TestRequest{
		Payload:  payloadBytes,
		Response: &inflightTxResponse,
		Method:   "POST",
		Route:    "/transactions",
		Auth:     "",
		Router:   router,
	}

	respInflight, errInflight := SetUpTestRequest(testReqInflight)
	assert.NoError(t, errInflight)
	assert.Equal(t, http.StatusCreated, respInflight.Code)
	assert.Equal(t, "QUEUED", inflightTxResponse.Status)
	assert.True(t, inflightTxResponse.Inflight)
	originalPreciseAmount := inflightTxResponse.PreciseAmount

	ds, err := database.NewDataSource(cnf)
	assert.NoError(t, err)
	committedTxn, err := pollForTransactionStatus(ctx, ds, inflightTxResponse.Reference+"_q", "INFLIGHT", 1*time.Second, 10*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "INFLIGHT", committedTxn.Status)

	// 2. Verify Initial Balances (Inflight)
	sbAfterInflight, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterInflight, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)

	expectedInitialInflightDebit := model.ApplyPrecision(&model.Transaction{Amount: inflightPayload.Amount, Precision: inflightPayload.Precision})
	expectedInitialInflightCredit := model.ApplyPrecision(&model.Transaction{Amount: inflightPayload.Amount, Precision: inflightPayload.Precision})

	assert.Equal(t, int64(0), sbAfterInflight.Balance.Int64(), "Source balance should be 0 before commit")
	assert.Equal(t, expectedInitialInflightDebit.Neg(expectedInitialInflightDebit).String(), sbAfterInflight.InflightBalance.String(), "Source inflight balance incorrect")
	assert.Equal(t, int64(0), dbAfterInflight.Balance.Int64(), "Destination balance should be 0 before commit")
	assert.Equal(t, expectedInitialInflightCredit.String(), dbAfterInflight.InflightBalance.String(), "Destination inflight balance incorrect")

	// 3. Partially Commit Transaction using Amount (float64)
	partialAmountFloat := 100.25 // Changed to include decimals
	commitPartialPayload := model2.InflightUpdate{
		Status:    "commit",
		Amount:    partialAmountFloat, // Using Amount (float64) instead of PreciseAmount
		SkipQueue: true,
	}
	commitPartialPayloadBytes, _ := request.ToJsonReq(&commitPartialPayload)
	var commitPartialTxResponse model.Transaction

	testReqPartialCommit := TestRequest{
		Payload:  commitPartialPayloadBytes,
		Response: &commitPartialTxResponse,
		Method:   "PUT",
		Route:    "/transactions/inflight/" + inflightTxResponse.TransactionID,
		Auth:     "",
		Router:   router,
	}

	respPartialCommit, errPartialCommit := SetUpTestRequest(testReqPartialCommit)
	assert.NoError(t, errPartialCommit)
	assert.Equal(t, http.StatusOK, respPartialCommit.Code)
	assert.Equal(t, "APPLIED", commitPartialTxResponse.Status)

	committedTxn, err = pollForTransactionStatus(ctx, ds, commitPartialTxResponse.Reference, "APPLIED", 1*time.Second, 10*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "APPLIED", committedTxn.Status)

	// Assert that the response PreciseAmount is what we expect from the float Amount and precision
	expectedPartialPreciseAmount := model.ApplyPrecision(&model.Transaction{Amount: partialAmountFloat, Precision: inflightPayload.Precision})
	assert.Equal(t, expectedPartialPreciseAmount.String(), commitPartialTxResponse.PreciseAmount.String())

	// 4. Verify Balances after Partial Commit
	sbAfterPartialCommit, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterPartialCommit, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)

	// Use expectedPartialPreciseAmount for balance assertions
	remainingInflightPreciseAmount := new(big.Int).Sub(originalPreciseAmount, expectedPartialPreciseAmount)

	assert.Equal(t, expectedPartialPreciseAmount.Neg(expectedPartialPreciseAmount).String(), sbAfterPartialCommit.Balance.String(), "Source balance incorrect after partial commit")
	assert.Equal(t, remainingInflightPreciseAmount.Neg(remainingInflightPreciseAmount).String(), sbAfterPartialCommit.InflightBalance.String(), "Source inflight balance incorrect after partial commit")
	assert.Equal(t, expectedPartialPreciseAmount.Neg(expectedPartialPreciseAmount).String(), dbAfterPartialCommit.Balance.String(), "Destination balance incorrect after partial commit")
	assert.Equal(t, remainingInflightPreciseAmount.Neg(remainingInflightPreciseAmount).String(), dbAfterPartialCommit.InflightBalance.String(), "Destination inflight balance incorrect after partial commit")

	// 5. Commit Remaining Transaction (by not specifying amount or precise_amount in payload)
	commitRemainingPayload := model2.InflightUpdate{
		Status:    "commit",
		SkipQueue: true,
		// Amount: 0.0, // Can be explicit 0.0 or absent due to omitempty
		// PreciseAmount is nil by default
	}
	commitRemainingPayloadBytes, _ := request.ToJsonReq(&commitRemainingPayload)
	var commitRemainingTxResponse model.Transaction

	testReqRemainingCommit := TestRequest{
		Payload:  commitRemainingPayloadBytes,
		Response: &commitRemainingTxResponse,
		Method:   "PUT",
		Route:    "/transactions/inflight/" + inflightTxResponse.TransactionID,
		Auth:     "",
		Router:   router,
	}

	respRemainingCommit, errRemainingCommit := SetUpTestRequest(testReqRemainingCommit)
	assert.NoError(t, errRemainingCommit)
	assert.Equal(t, http.StatusOK, respRemainingCommit.Code)
	assert.Equal(t, "APPLIED", commitRemainingTxResponse.Status)
	assert.Equal(t, remainingInflightPreciseAmount.String(), commitRemainingTxResponse.PreciseAmount.String(), "Remaining committed amount mismatch")

	committedTxn, err = pollForTransactionStatus(ctx, ds, commitRemainingTxResponse.Reference, "APPLIED", 1*time.Second, 10*time.Second)
	assert.NoError(t, err)
	assert.Equal(t, "APPLIED", committedTxn.Status)

	// 6. Verify Final Balances (Fully Committed)
	sbAfterFullCommit, _ := b.GetBalanceByID(ctx, sourceBalance.BalanceID, nil, false)
	dbAfterFullCommit, _ := b.GetBalanceByID(ctx, destBalance.BalanceID, nil, false)

	assert.Equal(t, originalPreciseAmount.Neg(originalPreciseAmount).String(), sbAfterFullCommit.Balance.String(), "Source balance incorrect after full commit")
	assert.Equal(t, int64(0), sbAfterFullCommit.InflightBalance.Int64(), "Source inflight balance should be 0 after full commit")
	assert.Equal(t, originalPreciseAmount.Neg(originalPreciseAmount).String(), dbAfterFullCommit.Balance.String(), "Destination balance incorrect after full commit")
	assert.Equal(t, int64(0), dbAfterFullCommit.InflightBalance.Int64(), "Destination inflight balance should be 0 after full commit")
}

// TestRefundTransaction_API exercises the POST /refund-transaction/:id
// handler — specifically the optional skip_queue body added so callers
// can request a synchronous refund.
//
// Three cases:
//   - no body  → backward-compatible, refund is queued (default).
//   - {"skip_queue": true} → refund is processed synchronously (APPLIED).
//   - malformed body → 400, not a panic or a silent default.
func TestRefundTransaction_API(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}
	ctx := context.Background()

	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	require.NoError(t, err)

	// applyTxn records a fresh, immediately-applied transaction and
	// returns its id — the thing a refund operates on.
	applyTxn := func(t *testing.T) string {
		t.Helper()
		src, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "EUR"})
		require.NoError(t, err)
		dst, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "EUR"})
		require.NoError(t, err)

		payload := model2.RecordTransaction{
			Amount:         100,
			Precision:      100,
			Reference:      "refund_api_" + gofakeit.UUID(),
			Description:    "refund API test",
			Currency:       "EUR",
			Source:         src.BalanceID,
			Destination:    dst.BalanceID,
			AllowOverDraft: true,
			SkipQueue:      true,
		}
		body, _ := request.ToJsonReq(&payload)
		var txn model.Transaction
		resp, err := SetUpTestRequest(TestRequest{
			Payload: body, Response: &txn, Method: "POST", Route: "/transactions", Router: router,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, resp.Code)
		require.Equal(t, "APPLIED", txn.Status)
		return txn.TransactionID
	}

	t.Run("no body keeps the default (queued) behavior", func(t *testing.T) {
		id := applyTxn(t)
		var refund model.Transaction
		resp, err := SetUpTestRequest(TestRequest{
			Payload:  nil, // bodiless — the historical call shape
			Response: &refund, Method: "POST",
			Route: "/refund-transaction/" + id, Router: router,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, resp.Code,
			"a bodiless refund must still succeed")
		require.Equal(t, id, refund.ParentTransaction,
			"refund must reference the original as parent")
	})

	t.Run("skip_queue true processes synchronously", func(t *testing.T) {
		id := applyTxn(t)
		body, _ := request.ToJsonReq(&refundBody{SkipQueue: true})
		var refund model.Transaction
		resp, err := SetUpTestRequest(TestRequest{
			Payload: body, Response: &refund, Method: "POST",
			Route: "/refund-transaction/" + id, Router: router,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, resp.Code)
		require.Equal(t, "APPLIED", refund.Status,
			"skip_queue=true must apply the refund synchronously")
		require.Equal(t, id, refund.ParentTransaction)
	})

	t.Run("malformed body is rejected with 400", func(t *testing.T) {
		id := applyTxn(t)
		var out map[string]interface{}
		resp, err := SetUpTestRequest(TestRequest{
			Payload:  strings.NewReader(`{"skip_queue": not-json`),
			Response: &out, Method: "POST",
			Route: "/refund-transaction/" + id, Router: router,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, resp.Code,
			"a malformed body must be rejected, not silently defaulted")
	})
}

// refundBody mirrors the handler's optional request shape so the test
// does not depend on the unexported refundTransactionRequest type.
type refundBody struct {
	SkipQueue bool `json:"skip_queue"`
}

// createInflightForBulk is a small helper that mirrors the inflight-creation
// dance used elsewhere in this file, returning the resulting transaction id.
func createInflightForBulk(t *testing.T, router *gin.Engine, source, dest, currency string, amount float64) string {
	t.Helper()
	payload := model2.RecordTransaction{
		Amount:         amount,
		Precision:      100,
		Reference:      "inflight_bulk_" + gofakeit.UUID(),
		Description:    "bulk inflight seed",
		Currency:       currency,
		Source:         source,
		Destination:    dest,
		AllowOverDraft: true,
		Inflight:       true,
		SkipQueue:      true,
	}
	payloadBytes, _ := request.ToJsonReq(&payload)
	var resp model.Transaction
	req := TestRequest{
		Payload:  payloadBytes,
		Response: &resp,
		Method:   "POST",
		Route:    "/transactions",
		Router:   router,
	}
	rec, err := SetUpTestRequest(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, rec.Code)
	require.Equal(t, "INFLIGHT", resp.Status)
	return resp.TransactionID
}

// TestBulkVoidInflight_Integration end-to-end verifies that the bulk void
// endpoint voids N independently-created inflight transactions in one call
// and reports per-item success in the response body.
func TestBulkVoidInflight_Integration(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	assert.NoError(t, err)

	src, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	assert.NoError(t, err)
	dst, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	assert.NoError(t, err)

	// 1. Create 3 independent inflight transactions
	ids := []string{
		createInflightForBulk(t, router, src.BalanceID, dst.BalanceID, "USD", 100),
		createInflightForBulk(t, router, src.BalanceID, dst.BalanceID, "USD", 200),
		createInflightForBulk(t, router, src.BalanceID, dst.BalanceID, "USD", 50),
	}

	// 2. Bulk-void them
	voidReq := model2.BulkInflightVoidRequest{TransactionIDs: ids, SkipQueue: true}
	voidBytes, _ := request.ToJsonReq(&voidReq)
	var voidResp model2.BulkInflightResponse
	rec, err := SetUpTestRequest(TestRequest{
		Payload:  voidBytes,
		Response: &voidResp,
		Method:   "POST",
		Route:    "/transactions/inflight/bulk/void",
		Router:   router,
	})
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, 3, voidResp.Succeeded)
	assert.Equal(t, 0, voidResp.Failed)
	require.Len(t, voidResp.Results, 3)
	for _, r := range voidResp.Results {
		assert.Equal(t, "succeeded", r.Status, "transaction %s should have succeeded", r.TransactionID)
	}

	// 3. Double-void: every id should now report ALREADY_VOIDED (per-item
	//    idempotency, not a bulk-level error). voidBytes is a *bytes.Buffer
	//    drained by the first ServeHTTP, so rebuild it for the retry.
	voidBytes2, _ := request.ToJsonReq(&voidReq)
	rec2, err := SetUpTestRequest(TestRequest{
		Payload:  voidBytes2,
		Response: &voidResp,
		Method:   "POST",
		Route:    "/transactions/inflight/bulk/void",
		Router:   router,
	})
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec2.Code)
	assert.Equal(t, 0, voidResp.Succeeded)
	assert.Equal(t, 3, voidResp.Failed)
	for _, r := range voidResp.Results {
		assert.Equal(t, "failed", r.Status)
		assert.Equal(t, "ALREADY_VOIDED", r.Code, "expected stable code on retry of voided txn")
	}

	// 4. Balances are back to zero (all inflight cleared)
	sb, _ := b.GetBalanceByID(ctx, src.BalanceID, nil, false)
	db, _ := b.GetBalanceByID(ctx, dst.BalanceID, nil, false)
	assert.Equal(t, int64(0), sb.InflightBalance.Int64())
	assert.Equal(t, int64(0), db.InflightBalance.Int64())
}

// TestBulkCommitInflight_Integration end-to-end verifies that the
// bulk commit endpoint commits N independent inflight transactions and
// surfaces per-id errors (e.g. NOT_FOUND for an unknown id mixed in)
// without aborting the rest of the batch.
func TestBulkCommitInflight_Integration(t *testing.T) {
	router, b, err := setupRouter()
	if err != nil {
		t.Fatalf("Failed to setup router: %v", err)
	}

	cnf, err := config.Fetch()
	require.NoError(t, err)
	cleanup := StartTestAsynqWorker(t, cnf, b, fmt.Sprintf("%s_%d", cnf.Queue.TransactionQueue, 1))
	defer cleanup()

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	assert.NoError(t, err)

	src, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "GBP"})
	assert.NoError(t, err)
	dst, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "GBP"})
	assert.NoError(t, err)

	// 1. Create 2 independent inflight transactions
	id1 := createInflightForBulk(t, router, src.BalanceID, dst.BalanceID, "GBP", 100)
	id2 := createInflightForBulk(t, router, src.BalanceID, dst.BalanceID, "GBP", 200)

	// 2. Bulk-commit them, plus a deliberately-unknown id to verify partial
	//    failure handling.
	commitReq := model2.BulkInflightCommitRequest{
		SkipQueue: true,
		Transactions: []model2.BulkInflightCommitItem{
			{TransactionID: id1},
			{TransactionID: id2},
			{TransactionID: "txn_does_not_exist"},
		},
	}
	commitBytes, _ := request.ToJsonReq(&commitReq)
	var resp model2.BulkInflightResponse
	rec, err := SetUpTestRequest(TestRequest{
		Payload:  commitBytes,
		Response: &resp,
		Method:   "POST",
		Route:    "/transactions/inflight/bulk/commit",
		Router:   router,
	})
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, 2, resp.Succeeded)
	assert.Equal(t, 1, resp.Failed)
	require.Len(t, resp.Results, 3)
	assert.Equal(t, "succeeded", resp.Results[0].Status)
	assert.Equal(t, "succeeded", resp.Results[1].Status)
	assert.Equal(t, "failed", resp.Results[2].Status)
	assert.Equal(t, "NOT_FOUND", resp.Results[2].Code)
}
