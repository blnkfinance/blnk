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
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	blnk "github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/api/middleware"
	model2 "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"

	"github.com/gin-gonic/gin"
	validation "github.com/go-ozzo/ozzo-validation/v4"
)

// transformTransaction prepares a transaction for API response by ensuring
// that metadata fields are properly represented as first-class fields.
// This maintains backward compatibility while keeping responses clean.
func transformTransaction(txn *model.Transaction) *model.Transaction {
	if txn == nil {
		return &model.Transaction{}
	}

	// Deep copy instead of shallow copy
	result := *txn

	// Deep copy the slices to avoid race conditions
	if txn.Sources != nil {
		result.Sources = make([]model.Distribution, len(txn.Sources))
		copy(result.Sources, txn.Sources)
	}

	if txn.Destinations != nil {
		result.Destinations = make([]model.Distribution, len(txn.Destinations))
		copy(result.Destinations, txn.Destinations)
	}

	// Deep copy the metadata map
	if txn.MetaData != nil {
		result.MetaData = make(map[string]interface{})
		for k, v := range txn.MetaData {
			result.MetaData[k] = v
		}
	}

	// Check for inflight flag in metadata and move it to the main field
	if result.MetaData != nil {
		if inflightVal, exists := result.MetaData["inflight"]; exists {
			if inflight, ok := inflightVal.(bool); ok && inflight {
				result.Inflight = true
				// Remove from metadata to avoid duplication
				delete(result.MetaData, "inflight")
			}
		}

		// If metadata is now empty, set it to nil
		if len(result.MetaData) == 0 {
			result.MetaData = nil
		}
	}

	return &result
}

// respondPreview writes a dry-run projection.
//
// The status is 200 rather than 201 because nothing was created. A projected
// rejection is still a 200: the request succeeded and the answer is "no".
//
// The rejection carries the same error code a real post would have returned,
// resolved through the classifier every other endpoint uses, so existing
// client-side handling for e.g. TXN_INSUFFICIENT_FUNDS works against a preview
// without change.
func (a Api) respondPreview(c *gin.Context, preview *model.TransactionPreview, err error) {
	if err != nil {
		respondError(c, err,
			withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound),
			withDefault(apierror.ErrTxnValidation))
		return
	}

	resolvePreviewRejectionCode(preview)
	c.JSON(http.StatusOK, preview)
}

// resolvePreviewRejectionCode fills in the error code a real post would have
// returned for a projected rejection, using the same classifier the other
// endpoints resolve errors through.
func resolvePreviewRejectionCode(preview *model.TransactionPreview) {
	if preview == nil || preview.Rejection == nil || preview.Rejection.Code != "" {
		return
	}

	code, ok := classifyMessage(preview.Rejection.Message)
	if !ok {
		code = apierror.ErrTxnValidation
	}
	preview.Rejection.Code = string(code)
}

// resolvePreviewRejectionCodes fills in rejection codes across a batch.
func resolvePreviewRejectionCodes(previews []model.TransactionPreview) {
	for i := range previews {
		resolvePreviewRejectionCode(&previews[i])
	}
}

func handleRecordTransactionValidationError(c *gin.Context, err error) {
	var validationErrors validation.Errors
	if errors.As(err, &validationErrors) {
		if precisionErr, ok := validationErrors["Precision"]; ok && errors.Is(precisionErr, model2.ErrPrecisionMustBeInteger) {
			respondCode(c, apierror.ErrTxnPrecisionNotInteger, precisionErr.Error(), nil)
			return
		}
	}

	if errors.Is(err, model2.ErrPrecisionMustBeInteger) {
		respondCode(c, apierror.ErrTxnPrecisionNotInteger, err.Error(), nil)
		return
	}

	respondCode(c, apierror.ErrTxnValidation, err.Error(), nil, withLegacyKey("errors"))
}

// QueueTransaction handles queuing a new transaction for later processing.
// It binds the incoming JSON request to a RecordTransaction object, validates it,
// and then queues the transaction. If any errors occur during validation or queuing,
// it responds with an appropriate error message.
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error in binding JSON or validating the transaction.
// - 201 Created: If the transaction is successfully queued.
func (a Api) QueueTransaction(c *gin.Context) {
	var newTransaction model2.RecordTransaction
	// Bind the incoming JSON request to the newTransaction model
	if err := c.ShouldBindJSON(&newTransaction); err != nil {
		logrus.WithError(err).Error("failed to bind transaction JSON")
		respondCode(c, apierror.ErrGenMalformedRequest, "Invalid input", nil)
		return
	}

	// Validate the transaction data
	err := newTransaction.ValidateRecordTransaction()
	if err != nil {
		handleRecordTransactionValidationError(c, err)
		return
	}

	// A dry run answers what the transaction would do and stops there, so it
	// never reaches the queue.
	if newTransaction.DryRun {
		preview, err := a.blnk.PreviewTransaction(c.Request.Context(), newTransaction.ToTransaction())
		a.respondPreview(c, preview, err)
		return
	}

	// Queue the transaction using the Blnk service. A retry that repeats a
	// recorded reference with the same money movement gets the recorded
	// transaction back, marked with the Idempotent-Replay header.
	resp, replayed, err := a.blnk.QueueTransactionIdempotent(c.Request.Context(), newTransaction.ToTransaction(), idempotencyAccess(c))
	if err != nil {
		logrus.WithError(err).Error("failed to queue transaction")
		respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound), withDefault(apierror.ErrTxnValidation))
		return
	}
	markIdempotentReplay(c, replayed)

	// Return a response with the queued transaction, properly transformed
	c.JSON(http.StatusCreated, transformTransaction(resp))
}

// IdempotentReplayHeader marks a response that returns a transaction or batch
// recorded by an earlier request with the same reference, instead of creating
// a new one.
const IdempotentReplayHeader = "Idempotent-Replay"

// idempotencyAccess says what this caller may learn about a recorded
// transaction whose reference its request repeats. The master key, and a
// server without auth, may read everything. An API key may read everything
// with transactions:read, and otherwise only what it created itself.
func idempotencyAccess(c *gin.Context) blnk.IdempotencyAccess {
	if isMasterKeyRequest(c) {
		return blnk.FullIdempotencyAccess
	}
	principal, ok := currentAPIKeyPrincipal(c)
	if !ok || principal == nil {
		if _, exists := c.Get("apiKey"); exists {
			return blnk.IdempotencyAccess{}
		}
		return blnk.FullIdempotencyAccess
	}
	return blnk.IdempotencyAccess{
		Owner:   principal.APIKeyID,
		ReadAll: middleware.HasPermission(principal.Scopes, middleware.ResourceTransactions, http.MethodGet),
	}
}

func markIdempotentReplay(c *gin.Context, replayed bool) {
	if replayed {
		c.Header(IdempotentReplayHeader, "true")
	}
}

// refundTransactionRequest is the optional JSON body of a refund
// request. It is OPTIONAL: an empty body keeps the default behavior
// (the refund is queued for asynchronous processing).
type refundTransactionRequest struct {
	// SkipQueue, when true, processes the refund synchronously instead
	// of placing it on the transaction queue — useful for time-sensitive
	// refunds where the caller needs immediate confirmation. Mirrors the
	// skip_queue flag on Create Transaction.
	SkipQueue bool `json:"skip_queue"`

	// DryRun projects the reversal and returns the resulting balances without
	// creating the refund. The parent transaction is not marked refunded, so a
	// real refund afterwards still succeeds.
	DryRun bool `json:"dry_run"`

	// MetaData is merged onto the metadata the reversal inherits from the
	// original transaction, with these keys winning on conflict. Use it to
	// classify the reversal — {"type": "refund"} — distinctly from the
	// movement it reverses.
	//
	// Merging rather than replacing keeps the keys the ledger sets on the
	// original, which downstream processing reads.
	MetaData map[string]interface{} `json:"meta_data,omitempty"`

	// Description replaces the reversal's description, which otherwise copies
	// the original transaction's.
	Description string `json:"description,omitempty"`
}

// RefundTransaction processes a refund for a transaction based on the given ID.
// It retrieves the transaction to be refunded and processes it in batches. If any errors
// occur during retrieval or processing, it responds with an appropriate error message.
//
// The JSON body is optional. {"skip_queue": true} processes the refund
// synchronously; an absent or empty body queues it (the default).
// "description" and "meta_data" set those fields on the reversal, which
// otherwise inherits the original transaction's.
//
// Refunding an applied transaction reverses the settled money. Refunding a
// voided transaction moves no money: it reopens the hold the void released,
// in its original direction and for the amount the void released, and the
// reopened hold is funds-checked like a new inflight transaction. Refunding a
// hold by its own id does both for each of its commits and voids.
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error in retrieving the transaction or no transaction is found to refund.
// - 201 Created: If the refund is successfully processed.
func (a Api) RefundTransaction(c *gin.Context) {
	id, passed := c.Params.Get("id")
	if !passed {
		respondCode(c, apierror.ErrGenMissingParameter, "id is required. pass id in the route /:id", nil)
		return
	}

	// The body is optional — the long-standing bodiless
	// `POST /refund-transaction/:id` must keep working unchanged. An
	// empty body makes encoding/json (via ShouldBindJSON) return io.EOF;
	// treat ONLY that as "no options supplied" and reject any other
	// bind error. Detecting emptiness via io.EOF is reliable regardless
	// of Content-Length / chunked transfer encoding.
	var req refundTransactionRequest
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		respondCode(c, apierror.ErrGenMalformedRequest, sanitizeBindError(err), nil)
		return
	}

	if req.DryRun {
		preview, err := a.blnk.PreviewRefund(c.Request.Context(), id)
		a.respondPreview(c, preview, err)
		return
	}

	refundOptions := blnk.RefundOptions{
		SkipQueue:   req.SkipQueue,
		Description: req.Description,
		MetaData:    req.MetaData,
	}

	transaction, err := a.blnk.ProcessRefundsInBatches(c.Request.Context(), id, refundOptions)
	if err != nil {
		respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound), withDefault(apierror.ErrGenBadRequest))
		return
	}
	if len(transaction) == 0 {
		respondCode(c, apierror.ErrTxnNotFound, "no transaction to refund", nil)
		return
	}
	resp := transformTransaction(transaction[0])
	c.JSON(http.StatusCreated, resp)
}

// GetTransaction retrieves a transaction by its ID.
// It returns the transaction details if found. If the ID is not provided or an error
// occurs while retrieving the transaction, it responds with an appropriate error message.
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error in retrieving the transaction or the ID is missing.
// - 200 OK: If the transaction is successfully retrieved.
func (a Api) GetTransaction(c *gin.Context) {
	id, passed := c.Params.Get("id")

	if !passed {
		respondCode(c, apierror.ErrGenMissingParameter, "id is required. pass id in the route /:id", nil)
		return
	}

	resp, err := a.blnk.GetTransaction(c.Request.Context(), id)
	if err != nil {
		respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound))
		return
	}

	c.JSON(http.StatusOK, transformTransaction(resp))
}

// GetTransactionByRef retrieves a transaction by its reference.
// It returns the transaction details if found. If the reference is not provided or an error
// occurs while retrieving the transaction, it responds with an appropriate error message.
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error in retrieving the transaction or the reference is missing.
// - 200 OK: If the transaction is successfully retrieved.
func (a Api) GetTransactionByRef(c *gin.Context) {
	reference, passed := c.Params.Get("reference")

	if !passed {
		respondCode(c, apierror.ErrGenMissingParameter, "reference is required. pass reference in the route /ref/:reference", nil)
		return
	}

	resp, err := a.blnk.GetTransactionByRef(c.Request.Context(), reference)
	if err != nil {
		respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound))
		return
	}

	c.JSON(http.StatusOK, transformTransaction(&resp))
}

// GetAllTransactions retrieves all transactions with pagination and optional filtering.
// Supports advanced filtering via query parameters in the format: field_operator=value
// Example filters:
//   - status_eq=APPLIED
//   - currency_in=USD,EUR
//   - amount_gte=1000
//   - created_at_between=2024-01-01|2024-12-31
//   - source_eq=bln_123
//   - destination_eq=bln_456
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error retrieving the transactions or invalid filters.
// - 200 OK: If the transactions are successfully retrieved.
func (a Api) GetAllTransactions(c *gin.Context) {
	// Extract limit and offset from query parameters
	limitStr := c.DefaultQuery("limit", "20")
	offsetStr := c.DefaultQuery("offset", "0")

	limitInt, err := strconv.Atoi(limitStr)
	if err != nil || limitInt <= 0 {
		limitInt = 20
	}

	offsetInt, err := strconv.Atoi(offsetStr)
	if err != nil || offsetInt < 0 {
		offsetInt = 0
	}

	// Check if advanced filters are present
	if HasFilters(c) {
		filters, parseErrors := ParseFiltersFromContext(c, nil)
		if len(parseErrors) > 0 {
			respondCode(c, apierror.ErrGenValidation, "invalid filter parameters", parseErrors,
				withLegacyKey("errors"), withLegacyValue(parseErrors))
			return
		}

		// Use the new filter method
		transactions, err := a.blnk.GetAllTransactionsWithFilter(c.Request.Context(), filters, limitInt, offsetInt)
		if err != nil {
			respondError(c, err)
			return
		}

		// Transform each transaction for response
		result := make([]*model.Transaction, len(transactions))
		for i := range transactions {
			result[i] = transformTransaction(&transactions[i])
		}

		c.JSON(http.StatusOK, result)
		return
	}

	// Fall back to legacy method when no filters are present
	transactions, err := a.blnk.GetAllTransactions(limitInt, offsetInt)
	if err != nil {
		respondError(c, err)
		return
	}

	// Transform each transaction for response
	result := make([]*model.Transaction, len(transactions))
	for i := range transactions {
		result[i] = transformTransaction(&transactions[i])
	}

	c.JSON(http.StatusOK, result)
}

// FilterTransactions filters transactions using a JSON request body.
// This endpoint accepts a POST request with filters specified in JSON format,
// providing more flexibility than query parameter filters.
//
// Request body format:
//
//	{
//	  "filters": [
//	    {"field": "status", "operator": "eq", "value": "APPLIED"},
//	    {"field": "amount", "operator": "gte", "value": 1000},
//	    {"field": "currency", "operator": "in", "values": ["USD", "EUR"]}
//	  ],
//	  "limit": 20,
//	  "offset": 0
//	}
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error parsing the filters or retrieving transactions.
// - 200 OK: If the transactions are successfully retrieved.
func (a Api) FilterTransactions(c *gin.Context) {
	filters, opts, limit, offset, err := ParseFiltersFromBody(c, "transactions")
	if err != nil {
		respondCode(c, apierror.ErrGenValidation, err.Error(), nil)
		return
	}

	transactions, count, err := a.blnk.GetAllTransactionsWithFilterAndOptions(c.Request.Context(), filters, opts, limit, offset)
	if err != nil {
		respondError(c, err)
		return
	}

	// Transform each transaction for response
	result := make([]*model.Transaction, len(transactions))
	for i := range transactions {
		result[i] = transformTransaction(&transactions[i])
	}

	if opts.IncludeCount {
		c.JSON(http.StatusOK, FilterResponse{Data: result, TotalCount: count})
	} else {
		c.JSON(http.StatusOK, result)
	}
}

// Zero requests the full remaining hold. Only an omitted or literal zero
// amount can select that behavior, even when a partial amount rounds to zero.
func (a Api) inflightAmount(ctx context.Context, db *sql.DB, id, action string, amount float64, precise *big.Int) (*big.Int, error) {
	if precise != nil {
		return precise, nil
	}
	if amount == 0 {
		return new(big.Int), nil
	}
	txn := &model.Transaction{Amount: amount, TransactionID: id}
	// A bulk parent can combine independent holds. Every worker receives
	// the same minor-unit integer, so one leg cannot supply the scale for
	// the others unless they agree. Include queued and nested split legs.
	if action == blnk.InflightActionCommit && strings.HasPrefix(id, "bulk_") {
		legs, err := a.blnk.GetInflightTransactionsByParentID(ctx, id, math.MaxInt32, 0)
		if err != nil {
			return nil, err
		}
		if len(legs) > 0 {
			txn.Precision = legs[0].Precision
			for _, leg := range legs[1:] {
				if leg.Precision != txn.Precision {
					return nil, apierror.APIError{
						Code: apierror.ErrTxnInvalidAmount, Message: "partial commit spans different precisions. Specify precise_amount or commit each hold separately",
					}
				}
			}
		}
	}
	if txn.Precision == 0 {
		scale, found, err := model.LookupTransactionPrecision(ctx, db, id)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, apierror.APIError{Code: apierror.ErrTxnNotFound, Message: "transaction precision not found"}
		}
		txn.Precision = scale
	}
	units := model.ApplyPrecision(txn)
	if action == blnk.InflightActionCommit && units.Sign() == 0 {
		return nil, apierror.APIError{Code: apierror.ErrTxnInvalidAmount, Message: "nonzero commit amount rounds to zero at the transaction precision"}
	}
	if action == blnk.InflightActionCommit {
		if err := model.CheckAmountPrecision(amount, txn.Precision); err != nil {
			return nil, err
		}
	}
	return units, nil
}

// UpdateInflightStatus updates the status of an inflight transaction based on the provided ID and status.
// It processes the transaction in batches according to the specified status (commit or void).
// If any errors occur during processing or if the status is unsupported, it responds with an appropriate error message.
//
// Parameters:
// - c: The Gin context containing the request and response.
//
// Responses:
// - 400 Bad Request: If there's an error in updating the status or if the ID or status is missing or unsupported.
// - 200 OK: If the inflight transaction status is successfully updated.
func (a Api) UpdateInflightStatus(c *gin.Context) {
	id, passed := c.Params.Get("txID")
	var req model2.InflightUpdate
	if !passed {
		respondCode(c, apierror.ErrGenMissingParameter, "id is required. pass id in the route /:id", nil)
		return
	}
	err := c.BindJSON(&req)
	if err != nil {
		respondCode(c, apierror.ErrGenMalformedRequest, sanitizeBindError(err), nil)
		return
	}

	status := req.Status
	if status != blnk.InflightActionCommit && status != blnk.InflightActionVoid {
		respondCode(c, apierror.ErrTxnInvalidStatusAction, "status not supported. use either commit or void", nil)
		return
	}

	// Resolved before the dry-run branch too: a plain `amount` is the normal
	// way callers request a partial commit, and skipping this resolution for
	// dry runs previously meant that field was silently ignored there,
	// letting an over-limit amount preview as would_apply: true.
	//
	// This does mean a dry run now reaches LookupTransactionPrecision, which
	// the branch used to sit ahead of because it writes into a package-level
	// precision cache. That is a read-through cache of a value that never
	// changes for a given transaction, so the entry a projection leaves is
	// the same one the real commit would have written and can never be
	// stale; the only cost is that a projection can contribute to the
	// entry-count bound that resets the map. Preferred over resolving the
	// amount twice, once per branch, and risking the two drifting apart —
	// which is the class of bug this resolution was moved to fix.
	cnf, err := config.Fetch()
	if err != nil {
		respondError(c, err)
		return
	}
	ds, err := database.GetDBConnection(cnf)
	if err != nil {
		respondError(c, err)
		return
	}

	if req.PreciseAmount != nil && req.PreciseAmount.Sign() <= 0 {
		respondCode(c, apierror.ErrTxnInvalidAmount, "precise_amount must be positive", nil)
		return
	}
	amount, err := a.inflightAmount(c.Request.Context(), ds.Conn, id, status, req.Amount, req.PreciseAmount)
	if err != nil {
		respondError(c, err)
		return
	}

	if req.DryRun {
		preview, err := a.blnk.PreviewInflightAction(c.Request.Context(), id, status, amount)
		a.respondPreview(c, preview, err)
		return
	}

	// Default: route the action through the inflight-commit queue. The response
	// is the still-inflight parent plus a queued marker; the worker applies it.
	opts := blnk.InflightActionOptions{MetaData: req.MetaData}

	if !req.SkipQueue {
		txn, queued, err := a.blnk.QueueInflightActionWithOptions(c.Request.Context(), id, amount, status, req.Reference, opts)
		if err != nil {
			if errors.Is(err, blnk.ErrInflightActionQueued) {
				respondCode(c, apierror.ErrGenConflict, "a commit or void is already queued for this transaction", nil)
				return
			}
			respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound), withDefault(apierror.ErrGenBadRequest))
			return
		}
		if !queued {
			c.JSON(http.StatusOK, transformTransaction(txn))
			return
		}
		c.JSON(http.StatusOK, queuedInflightResponse{Transaction: transformTransaction(txn), Queued: true})
		return
	}

	// skip_queue: process synchronously (legacy behavior).
	transaction, err := a.blnk.ProcessTransactionInBatches(c.Request.Context(), id, amount, 1, false, a.blnk.GetInflightTransactionsByParentID, a.blnk.InflightWorkerWithOptions(status, req.Reference, opts))
	if err != nil {
		respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound), withDefault(apierror.ErrGenBadRequest))
		return
	}
	if len(transaction) == 0 {
		respondCode(c, apierror.ErrTxnNotInflight, "no transaction to "+status, nil)
		return
	}

	c.JSON(http.StatusOK, transformTransaction(transaction[0]))
}

// queuedInflightResponse is the body returned when a commit/void is queued. The
// embedded transaction promotes all its fields to the top level (unchanged for
// existing clients); `queued` marks that the action was accepted but not yet
// applied (the transaction is still INFLIGHT).
type queuedInflightResponse struct {
	*model.Transaction
	Queued bool `json:"queued"`
}

// CreateBulkTransactions handles the creation of multiple transactions in a batch.
// It parses the request, calls the Blnk service to handle the core logic,
// and returns the appropriate HTTP response based on the result.
func (a Api) CreateBulkTransactions(c *gin.Context) {
	var req model2.BulkTransactionRequest
	if err := c.BindJSON(&req); err != nil {
		respondCode(c, apierror.ErrGenMalformedRequest, "Invalid request body: "+sanitizeBindError(err), nil)
		return
	}

	if len(req.Transactions) == 0 {
		respondCode(c, apierror.ErrTxnBulkEmpty, "transactions cannot be empty", nil)
		return
	}
	if len(req.Transactions) > model2.MaxBulkTransactionItems {
		respondCode(c, apierror.ErrTxnBulkLimitExceeded,
			"too many transactions; max is "+strconv.Itoa(model2.MaxBulkTransactionItems), nil)
		return
	}

	for i, transaction := range req.Transactions {
		if transaction == nil {
			respondCode(c, apierror.ErrTxnValidation, "transactions["+strconv.Itoa(i)+"] is required",
				gin.H{"index": i}, withLegacyKey("errors"))
			return
		}

		if err := transaction.ValidateRecordTransaction(); err != nil {
			respondCode(c, apierror.ErrTxnValidation, "transactions["+strconv.Itoa(i)+"]: "+err.Error(),
				gin.H{"index": i}, withLegacyKey("errors"))
			return
		}
	}

	bulkReq := req.ToBulkTransactionRequest()

	// Projected after the per-item validation above, so a dry run is held to
	// the same input rules as a real batch, but before anything is dispatched.
	if req.DryRun {
		preview, err := a.blnk.PreviewBulkTransactions(c.Request.Context(), bulkReq)
		if err != nil {
			respondError(c, err,
				withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound),
				withDefault(apierror.ErrTxnValidation))
			return
		}
		resolvePreviewRejectionCodes(preview.Results)
		c.JSON(http.StatusOK, preview)
		return
	}

	// Call the service layer method to handle bulk transaction creation. A
	// retry whose items are already recorded in one batch gets that batch.
	result, replayed, err := a.blnk.CreateBulkTransactionsIdempotent(c.Request.Context(), bulkReq, idempotencyAccess(c))
	// Handle the response based on the result and error from the service layer
	if err != nil {
		// Some failures (e.g. async-bulk semaphore saturation) return a nil
		// result alongside a typed API error; surface that error's own status
		// code instead of dereferencing the nil result.
		if result == nil {
			respondError(c, err, withDefault(apierror.ErrGenBadRequest))
			return
		}
		// If there was an error during synchronous processing.
		// The code is resolved from the error itself, not from result.Error:
		// the batch error wraps whatever the failing item raised, so a typed
		// APIError — BAL_NOT_FOUND for a missing source balance, say —
		// resolves to its own code here exactly as it does on the single-
		// transaction route. Matching on the flattened message instead would
		// hit the broad "transaction ... not found" pattern first and report
		// TXN_NOT_FOUND for a balance that does not exist. batch_id stays a
		// top-level sibling field.
		logrus.WithError(err).WithField("batch_id", result.BatchID).Error("bulk transaction API error")
		code, ok := resolveErrorCode(err)
		if !ok {
			code = apierror.ErrGenBadRequest
		}
		c.JSON(apierror.StatusForCode(code), gin.H{
			"error":        result.Error, // Use the detailed error from the result
			"batch_id":     result.BatchID,
			"error_detail": apierror.NewErrorResponse(code, result.Error, gin.H{"batch_id": result.BatchID}).Error,
		})
		return
	}

	// Handle successful responses
	markIdempotentReplay(c, replayed)
	if bulkReq.RunAsync {
		// Async request acknowledged
		c.JSON(http.StatusAccepted, gin.H{
			"message":  "Bulk transaction processing started",
			"batch_id": result.BatchID,
			"status":   result.Status, // Should be "processing"
		})
	} else {
		// Synchronous request completed successfully
		c.JSON(http.StatusCreated, gin.H{
			"batch_id":          result.BatchID,
			"status":            result.Status, // Should be "applied" or "inflight"
			"transaction_count": result.TransactionCount,
		})
	}
}

func (a Api) GetTransactionLineage(c *gin.Context) {
	id, passed := c.Params.Get("id")
	if !passed {
		respondCode(c, apierror.ErrGenMissingParameter, "id is required. pass id in the route /:id", nil)
		return
	}

	lineage, err := a.blnk.GetTransactionLineage(c.Request.Context(), id)
	if err != nil {
		respondError(c, err, withUpgrade(apierror.ErrGenNotFound, apierror.ErrTxnNotFound))
		return
	}

	c.JSON(http.StatusOK, lineage)
}

// RecoverQueuedTransactions triggers manual recovery of stuck queued transactions.
// Accepts an optional "threshold" query parameter (e.g. "5m", "10m") specifying
// the minimum age of transactions to recover. Defaults to 2 minutes, which is also
// the enforced minimum.
func (a Api) RecoverQueuedTransactions(c *gin.Context) {
	threshold := 2 * time.Minute
	if thresholdStr := c.Query("threshold"); thresholdStr != "" {
		parsed, err := time.ParseDuration(thresholdStr)
		if err != nil {
			respondCode(c, apierror.ErrGenValidation, "invalid threshold duration: "+err.Error(), nil)
			return
		}
		threshold = parsed
	}

	recovered, err := a.blnk.RecoverQueuedTransactions(c.Request.Context(), threshold)
	if err != nil {
		respondError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{"recovered": recovered, "threshold": threshold.String()})
}

// bulkInflightPreview projects a bulk commit or void without settling anything.
//
// Items are projected independently rather than cumulatively, because that
// is how BulkInflightUpdate really runs them: across a worker pool with no
// ordering between items, so no item can be said to observe another's
// effect. Each item is therefore projected against the balances as they
// stand, and the batch-level balances a cumulative projection would report
// are deliberately omitted.
//
// A per-item projection failure is reported as that item's rejection rather
// than failing the whole request, mirroring BulkInflightUpdate, whose
// per-item failures do not abort the rest of the batch. Only an
// infrastructure error aborts.
func (a Api) bulkInflightPreview(ctx context.Context, action string, items []blnk.BulkInflightItem) model.BulkTransactionPreview {
	preview := model.BulkTransactionPreview{
		DryRun:     true,
		WouldApply: true,
		Cumulative: false,
		Results:    make([]model.TransactionPreview, 0, len(items)),
	}
	preview.Notes = append(preview.Notes,
		"items are dispatched across a worker pool, so each is projected independently against current balances and real execution order is not guaranteed")

	// A transaction id repeated in one batch is projected once per occurrence,
	// and each occurrence sees the hold still standing — so every one of them
	// reports would_apply. Really running that batch settles the hold once and
	// fails the rest, against a hold that is gone or already taken.
	//
	// The duplicate is reported rather than resolved. Which occurrence wins is
	// decided by the worker pool, so marking a particular one as the loser
	// would assert an ordering the ledger does not provide — the same reason
	// the batch above is projected independently rather than cumulatively.
	// Saying that only one can settle is both true and all that is knowable.
	seen := make(map[string]bool, len(items))
	dupes := make([]string, 0)
	for _, item := range items {
		if seen[item.TransactionID] {
			dupes = append(dupes, item.TransactionID)
			continue
		}
		seen[item.TransactionID] = true
	}
	if len(dupes) > 0 {
		preview.AddNote(fmt.Sprintf(
			"transaction id appears more than once in this batch (%s); the occurrences settle the same hold, so only one of them can succeed and which one is not determined",
			strings.Join(uniqueStrings(dupes), ", ")))
	}

	for _, item := range items {
		itemPreview, err := a.blnk.PreviewInflightAction(ctx, item.TransactionID, action, item.Amount)
		if err != nil {
			// The id could not be resolved at all (missing, or an
			// infrastructure failure). Report it against the item rather than
			// discarding the projections already gathered.
			itemPreview = &model.TransactionPreview{
				DryRun:     true,
				WouldApply: false,
				Operation:  action,
				Rejection:  &model.PreviewRejection{Message: err.Error()},
			}
		}
		if !itemPreview.WouldApply {
			preview.WouldApply = false
		}
		preview.Results = append(preview.Results, *itemPreview)
	}

	resolvePreviewRejectionCodes(preview.Results)
	return preview
}

// uniqueStrings returns in, de-duplicated, preserving first-seen order.
func uniqueStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

// bulkInflightMaxWorkers caps the worker-pool size used by the bulk handlers.
// 8 is a deliberate compromise: large enough to win meaningful concurrency
// vs sequential N round-trips, small enough not to flood the lock service or
// connection pool when many bulk calls are in flight.
const bulkInflightMaxWorkers = 8

// toAPIResults converts service-layer BulkInflightOutcome values to the
// public BulkInflightResult shape returned by the handlers.
func toAPIResults(outcomes []blnk.BulkInflightOutcome) (model2.BulkInflightResponse, int) {
	resp := model2.BulkInflightResponse{
		Results: make([]model2.BulkInflightResult, len(outcomes)),
	}
	for i, o := range outcomes {
		r := model2.BulkInflightResult{TransactionID: o.TransactionID}
		if o.Err == nil {
			r.Status = "succeeded"
			resp.Succeeded++
		} else {
			r.Status = "failed"
			r.Code = o.Code
			r.Message = o.Err.Error()
			resp.Failed++
		}
		resp.Results[i] = r
	}
	return resp, resp.Failed
}

// BulkVoidInflight voids many independently-created inflight transactions
// in a single call. Each id is processed in its own worker; per-item
// failures are reported in the response body and do not abort the rest of
// the batch. Returns 200 with the breakdown even when some items fail.
//
// Responses:
// - 400 Bad Request: malformed payload, empty list, or > MaxBulkInflightItems.
// - 200 OK: bulk processed; see succeeded/failed counts in body.
func (a Api) BulkVoidInflight(c *gin.Context) {
	var req model2.BulkInflightVoidRequest
	if err := c.BindJSON(&req); err != nil {
		respondCode(c, apierror.ErrGenMalformedRequest, sanitizeBindError(err), nil)
		return
	}
	if len(req.TransactionIDs) == 0 {
		respondCode(c, apierror.ErrTxnBulkEmpty, "transaction_ids cannot be empty", nil)
		return
	}
	if len(req.TransactionIDs) > model2.MaxBulkInflightItems {
		respondCode(c, apierror.ErrTxnBulkLimitExceeded, "too many transaction_ids; max is "+strconv.Itoa(model2.MaxBulkInflightItems), nil)
		return
	}

	items := make([]blnk.BulkInflightItem, len(req.TransactionIDs))
	for i, id := range req.TransactionIDs {
		items[i] = blnk.BulkInflightItem{TransactionID: id}
	}

	// Ahead of both the queueing and the synchronous branch: a dry run must
	// not release a hold on either path.
	if req.DryRun {
		c.JSON(http.StatusOK, a.bulkInflightPreview(c.Request.Context(), blnk.InflightActionVoid, items))
		return
	}

	if !req.SkipQueue {
		c.JSON(http.StatusOK, a.queueBulkInflight(c.Request.Context(), blnk.InflightActionVoid, items))
		return
	}

	outcomes, err := a.blnk.BulkInflightUpdate(c.Request.Context(), blnk.BulkInflightVoid, items, bulkInflightMaxWorkers)
	if err != nil {
		respondError(c, err, withDefault(apierror.ErrGenBadRequest))
		return
	}
	resp, _ := toAPIResults(outcomes)
	c.JSON(http.StatusOK, resp)
}

// queueBulkInflight enqueues a commit/void per item and builds the per-item
// response: QUEUED on success, ALREADY_QUEUED when one is already in flight
// (both count as accepted), and a classified failure code if pre-validation
// rejects the item synchronously.
func (a Api) queueBulkInflight(ctx context.Context, action string, items []blnk.BulkInflightItem) model2.BulkInflightResponse {
	resp := model2.BulkInflightResponse{Results: make([]model2.BulkInflightResult, 0, len(items))}
	for _, it := range items {
		_, _, err := a.blnk.QueueInflightAction(ctx, it.TransactionID, it.Amount, action, "")
		switch {
		case err == nil:
			resp.Results = append(resp.Results, model2.BulkInflightResult{TransactionID: it.TransactionID, Status: "queued", Code: "QUEUED"})
			resp.Succeeded++
		case errors.Is(err, blnk.ErrInflightActionQueued):
			resp.Results = append(resp.Results, model2.BulkInflightResult{TransactionID: it.TransactionID, Status: "queued", Code: "ALREADY_QUEUED", Message: err.Error()})
			resp.Succeeded++
		default:
			resp.Results = append(resp.Results, model2.BulkInflightResult{TransactionID: it.TransactionID, Status: "failed", Code: blnk.ClassifyInflightError(err), Message: err.Error()})
			resp.Failed++
		}
	}
	return resp
}

// BulkCommitInflight commits many independently-created inflight
// transactions in a single call. Unlike the void variant, each item may
// carry an optional `amount` / `precise_amount` for partial commits; zero
// or missing means commit the full remaining inflight amount.
//
// Responses:
// - 400 Bad Request: malformed payload, empty list, or > MaxBulkInflightItems.
// - 200 OK: bulk processed; see succeeded/failed counts in body.
func (a Api) BulkCommitInflight(c *gin.Context) {
	var req model2.BulkInflightCommitRequest
	if err := c.BindJSON(&req); err != nil {
		respondCode(c, apierror.ErrGenMalformedRequest, sanitizeBindError(err), nil)
		return
	}
	if len(req.Transactions) == 0 {
		respondCode(c, apierror.ErrTxnBulkEmpty, "transactions cannot be empty", nil)
		return
	}
	if len(req.Transactions) > model2.MaxBulkInflightItems {
		respondCode(c, apierror.ErrTxnBulkLimitExceeded, "too many transactions; max is "+strconv.Itoa(model2.MaxBulkInflightItems), nil)
		return
	}

	cnf, err := config.Fetch()
	if err != nil {
		respondError(c, err)
		return
	}
	ds, err := database.GetDBConnection(cnf)
	if err != nil {
		respondError(c, err)
		return
	}

	// Keep invalid items away from both dispatch paths. Insert their errors
	// back at their original positions to preserve response order.
	items := make([]blnk.BulkInflightItem, 0, len(req.Transactions))
	type rejectedCommit struct {
		index   int
		code    apierror.ErrorCode
		message string
	}
	var rejected []rejectedCommit
	for i, it := range req.Transactions {
		amount, err := a.inflightAmount(c.Request.Context(), ds.Conn, it.TransactionID, blnk.InflightActionCommit, it.Amount, it.PreciseAmount)
		if err != nil {
			var invalid apierror.APIError
			if !errors.As(err, &invalid) || (invalid.Code != apierror.ErrTxnInvalidAmount && invalid.Code != apierror.ErrTxnNotFound) {
				respondError(c, err)
				return
			}
			rejected = append(rejected, rejectedCommit{index: i, code: invalid.Code, message: invalid.Message})
			continue
		}
		items = append(items, blnk.BulkInflightItem{TransactionID: it.TransactionID, Amount: amount})
	}

	// Ahead of both the queueing and the synchronous branch: a dry run must
	// not settle a hold on either path.
	if req.DryRun {
		preview := a.bulkInflightPreview(c.Request.Context(), blnk.InflightActionCommit, items)
		for _, rejection := range rejected {
			preview.WouldApply = false
			preview.Results = slices.Insert(preview.Results, rejection.index, model.TransactionPreview{
				DryRun: true, Operation: blnk.InflightActionCommit,
				Rejection: &model.PreviewRejection{Code: string(rejection.code), Message: rejection.message},
			})
		}
		c.JSON(http.StatusOK, preview)
		return
	}

	var resp model2.BulkInflightResponse
	if !req.SkipQueue {
		resp = a.queueBulkInflight(c.Request.Context(), blnk.InflightActionCommit, items)
	} else if len(items) > 0 {
		outcomes, err := a.blnk.BulkInflightUpdate(c.Request.Context(), blnk.BulkInflightCommit, items, bulkInflightMaxWorkers)
		if err != nil {
			respondError(c, err, withDefault(apierror.ErrGenBadRequest))
			return
		}
		resp, _ = toAPIResults(outcomes)
	}
	for _, rejection := range rejected {
		resp.Failed++
		resp.Results = slices.Insert(resp.Results, rejection.index, model2.BulkInflightResult{
			TransactionID: req.Transactions[rejection.index].TransactionID, Status: "failed", Code: strings.TrimPrefix(string(rejection.code), "TXN_"), Message: rejection.message,
		})
	}
	c.JSON(http.StatusOK, resp)
}
