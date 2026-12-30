package model

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"sync"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/shopspring/decimal"
)

// precisionCache stores transaction precisions fetched from the database.
// It is read-through over the database (the source of truth) and is bounded
// and concurrency-safe via precisionCacheMu.
// ErrOverdraftLimitExceeded is returned when a transaction would take its
// source balance past the overdraft limit. Callers match it with errors.Is.
var ErrOverdraftLimitExceeded = errors.New("transaction exceeds overdraft limit")

var (
	precisionCacheMu sync.RWMutex
	precisionCache   = make(map[string]float64)
)

const precisionCacheMaxEntries = 100_000

// getCachedPrecision returns a cached precision for transactionID, if present.
func getCachedPrecision(transactionID string) (float64, bool) {
	precisionCacheMu.RLock()
	defer precisionCacheMu.RUnlock()
	precision, found := precisionCache[transactionID]
	return precision, found
}

// setCachedPrecision stores a precision, resetting the cache if it reaches the
// size bound (entries are immutable, so a reset only forces re-fetches).
func setCachedPrecision(transactionID string, precision float64) {
	precisionCacheMu.Lock()
	defer precisionCacheMu.Unlock()
	if len(precisionCache) >= precisionCacheMaxEntries {
		precisionCache = make(map[string]float64)
	}
	precisionCache[transactionID] = precision
}

// GenerateUUIDWithSuffix generates a UUID with a given module name as a suffix.
// This is useful for creating unique identifiers with context-specific prefixes.
func GenerateUUIDWithSuffix(module string) string {
	id := uuid.New() // Generate a new UUID.
	uuidStr := id.String()
	idWithSuffix := fmt.Sprintf("%s_%s", module, uuidStr) // Append the module as a suffix to the UUID.
	return idWithSuffix
}

// Int64ToBigInt converts an int64 value to a *big.Int.
// This is useful for handling large numbers in computations such as financial transactions.
func Int64ToBigInt(value int64) *big.Int {
	return big.NewInt(value) // Create a new big.Int from an int64 value.
}

// HashTxn generates a SHA-256 hash of a transaction's relevant fields.
// This ensures the integrity of the transaction by creating a unique hash from its details.
func (transaction *Transaction) HashTxn() string {
	data := fmt.Sprintf("%s%s%s%s%s", strconv.FormatFloat(transaction.Amount, 'f', -1, 64), transaction.Reference, transaction.Currency, transaction.Source, transaction.Destination)
	hash := sha256.Sum256([]byte(data)) // Hash the concatenated data.
	return hex.EncodeToString(hash[:])  // Return the hex-encoded hash.
}

// compare compares two *big.Int values based on the provided condition (e.g., >, <, ==).
// Returns true if the condition holds, otherwise false.
func compare(value *big.Int, condition string, compareTo *big.Int) bool {
	cmp := value.Cmp(compareTo) // Compare value and compareTo.
	switch condition {
	case ">":
		return cmp > 0
	case "<":
		return cmp < 0
	case ">=":
		return cmp >= 0
	case "<=":
		return cmp <= 0
	case "!=":
		return cmp != 0
	// The table's check constraint stores equality as '=', so that is the
	// spelling monitors actually carry; '==' is accepted as well because the
	// API has always advertised it.
	case "=", "==":
		return cmp == 0
	}
	return false
}

// InitializeBalanceFields initializes all the fields of the Balance struct that might be nil.
// This ensures that all balance-related fields have valid *big.Int values for further operations.
func (balance *Balance) InitializeBalanceFields() {
	if balance.InflightDebitBalance == nil {
		balance.InflightDebitBalance = big.NewInt(0)
	}
	if balance.InflightCreditBalance == nil {
		balance.InflightCreditBalance = big.NewInt(0)
	}
	if balance.InflightBalance == nil {
		balance.InflightBalance = big.NewInt(0)
	}
	if balance.DebitBalance == nil {
		balance.DebitBalance = big.NewInt(0)
	}
	if balance.CreditBalance == nil {
		balance.CreditBalance = big.NewInt(0)
	}
	if balance.Balance == nil {
		balance.Balance = big.NewInt(0)
	}
}

// addCredit adds the specified amount to the credit balances (either inflight or regular).
// inflight indicates whether the credit is inflight or not.
func (balance *Balance) addCredit(amountBigInt *big.Int, inflight bool) {
	balance.InitializeBalanceFields() // Ensure balance fields are initialized.

	if inflight {
		balance.InflightCreditBalance.Add(balance.InflightCreditBalance, amountBigInt)
	} else {
		balance.CreditBalance.Add(balance.CreditBalance, amountBigInt)
	}
}

// addDebit adds the specified amount to the debit balances (either inflight or regular).
// inflight indicates whether the debit is inflight or not.
func (balance *Balance) addDebit(amountBigInt *big.Int, inflight bool) {
	balance.InitializeBalanceFields()
	if inflight {
		balance.InflightDebitBalance.Add(balance.InflightDebitBalance, amountBigInt)
	} else {
		balance.DebitBalance.Add(balance.DebitBalance, amountBigInt)
	}
}

// computeBalance computes the overall balance for inflight and normal balances.
// inflight indicates whether the inflight balance or regular balance should be computed.
func (balance *Balance) computeBalance(inflight bool) {
	balance.InitializeBalanceFields()
	if inflight {
		balance.InflightBalance.Sub(balance.InflightCreditBalance, balance.InflightDebitBalance)
		return
	}
	balance.Balance.Sub(balance.CreditBalance, balance.DebitBalance)
}

// canProcessTransaction checks if a transaction can be processed given the source balance.
// It returns an error if the balance is insufficient and overdraft is not allowed.
// This function includes inflight balances and optionally queued balances in the available balance calculation
// to prevent creating transactions that would exceed the actual available funds.
func canProcessTransaction(transaction *Transaction, sourceBalance *Balance) error {
	if transaction.AllowOverdraft && transaction.OverdraftLimit == 0 {
		// If unconditional overdraft is allowed, skip all balance checks
		return nil
	}

	// Initialize balance fields to ensure inflight balances are not nil
	sourceBalance.InitializeBalanceFields()

	// Convert transaction.PreciseAmount to *big.Int for comparison.
	transactionAmount := transaction.PreciseAmount

	// Calculate available balance by subtracting inflight balances from committed balance
	// This ensures inflight balances are considered when checking if new transactions can be processed
	availableBalance := new(big.Int).Sub(sourceBalance.Balance, sourceBalance.InflightDebitBalance)

	// If queued balances are available (when enable_queued_checks is on), also subtract queued debit balance
	// This provides an even more comprehensive check by considering pending queued transactions
	if sourceBalance.QueuedDebitBalance != nil {
		availableBalance = new(big.Int).Sub(availableBalance, sourceBalance.QueuedDebitBalance)
	}

	if availableBalance.Cmp(transactionAmount) >= 0 {
		// Sufficient funds considering inflight and queued debits
		return nil
	}

	// Insufficient funds, check if within overdraft limit
	if transaction.OverdraftLimit > 0 {
		// Calculate the resulting balance after transaction, considering inflight and queued debits
		resultingBalance := new(big.Int).Sub(availableBalance, transactionAmount)

		// Convert overdraft limit to big.Int with precision applied using
		// decimal arithmetic: int64(limit*precision) truncates binary-float
		// products (0.29*100 -> 28), rejecting transactions exactly at the
		// configured limit. Keep the result as a big.Int too: a valid limit
		// at a large precision can exceed int64 even for small major amounts.
		// BigInt truncates a positive fractional minor unit so the ledger
		// never grants more overdraft than the configured ceiling.
		overdraftLimitBigInt := decimal.NewFromFloat(transaction.OverdraftLimit).
			Mul(decimal.NewFromFloat(transaction.Precision)).BigInt()

		// Negative of overdraft limit (as balance will be negative)
		negativeOverdraftLimit := new(big.Int).Neg(overdraftLimitBigInt)

		// Check if resulting balance is within overdraft limit
		if resultingBalance.Cmp(negativeOverdraftLimit) >= 0 {
			return nil
		}
		return ErrOverdraftLimitExceeded
	}

	// Insufficient funds and no overdraft allowed
	return fmt.Errorf("insufficient funds in source balance")
}

// checkSufficientInflightDebit returns an error when the inflight debit balance
// cannot cover amount.
func (balance *Balance) checkSufficientInflightDebit(amount *big.Int) error {
	if balance.InflightDebitBalance.Cmp(amount) < 0 {
		return fmt.Errorf("insufficient inflight debit balance: have %s, need %s",
			balance.InflightDebitBalance.String(), amount.String())
	}
	return nil
}

// checkSufficientInflightCredit mirrors checkSufficientInflightDebit for the credit side.
func (balance *Balance) checkSufficientInflightCredit(amount *big.Int) error {
	if balance.InflightCreditBalance.Cmp(amount) < 0 {
		return fmt.Errorf("insufficient inflight credit balance: have %s, need %s",
			balance.InflightCreditBalance.String(), amount.String())
	}
	return nil
}

// CommitInflightDebit commits a debit from the inflight balance and adds it to the
// debit balance, returning an error if the inflight hold cannot cover the amount.
func (balance *Balance) CommitInflightDebit(transaction *Transaction) error {
	balance.InitializeBalanceFields()
	transactionAmount := ApplyPrecision(transaction)

	if err := balance.checkSufficientInflightDebit(transactionAmount); err != nil {
		return err
	}
	// Deduct from inflight and add to regular debit balance.
	balance.InflightDebitBalance.Sub(balance.InflightDebitBalance, transactionAmount)
	balance.DebitBalance.Add(balance.DebitBalance, transactionAmount)
	balance.computeBalance(true)  // Recompute inflight balance.
	balance.computeBalance(false) // Recompute regular balance.
	return nil
}

// CommitInflightCredit commits a credit from the inflight balance and adds it to the credit balance.
func (balance *Balance) CommitInflightCredit(transaction *Transaction) error {
	balance.InitializeBalanceFields()
	transactionAmount := ApplyPrecision(transaction)

	if err := balance.checkSufficientInflightCredit(transactionAmount); err != nil {
		return err
	}
	// Deduct from inflight and add to regular credit balance.
	balance.InflightCreditBalance.Sub(balance.InflightCreditBalance, transactionAmount)
	balance.CreditBalance.Add(balance.CreditBalance, transactionAmount)
	balance.computeBalance(true)  // Recompute inflight balance.
	balance.computeBalance(false) // Recompute regular balance.
	return nil
}

// RollbackInflightCredit rolls back (decreases) the inflight credit balance by the specified amount.
func (balance *Balance) RollbackInflightCredit(amount *big.Int) error {
	balance.InitializeBalanceFields()
	if err := balance.checkSufficientInflightCredit(amount); err != nil {
		return err
	}
	balance.InflightCreditBalance.Sub(balance.InflightCreditBalance, amount)
	balance.computeBalance(true) // Update inflight balance.
	return nil
}

// RollbackInflightDebit rolls back (decreases) the inflight debit balance by the specified amount.
func (balance *Balance) RollbackInflightDebit(amount *big.Int) error {
	balance.InitializeBalanceFields()
	if err := balance.checkSufficientInflightDebit(amount); err != nil {
		return err
	}
	balance.InflightDebitBalance.Sub(balance.InflightDebitBalance, amount)
	balance.computeBalance(true) // Update inflight balance.
	return nil
}

// ApplyPrecision handles both operations involving precision:
// 1. If PreciseAmount exists: converts it to a decimal Amount
// 2. If Amount exists: converts it to a PreciseAmount
// This function is now a wrapper that sets default precision if needed and calls applyPrecisionLogic.
func ApplyPrecision(transaction *Transaction) *big.Int {
	if transaction.Precision == 0 {
		transaction.Precision = 1
	}
	return applyPrecisionLogic(transaction)
}

// applyPrecisionLogic contains the core logic for converting amounts based on precision.
// It assumes transaction.Precision has been set appropriately before this call.
func applyPrecisionLogic(transaction *Transaction) *big.Int {
	// Ensure precision is not zero to avoid division by zero, though ApplyPrecision and ApplyPrecisionWithDBLookup should handle this.
	if transaction.Precision == 0 {
		logrus.Warn("applyPrecisionLogic called with transaction.Precision = 0, defaulting to 1")
		transaction.Precision = 1
	}

	if transaction.PreciseAmount != nil && transaction.PreciseAmount.Cmp(big.NewInt(0)) > 0 {
		convertPreciseToDecimal(transaction)
		return transaction.PreciseAmount
	}

	transaction.PreciseAmount = convertDecimalToPrecise(transaction)
	// Always materialize AmountString, including for a precise amount of 0.
	// The persist path writes AmountString into a numeric column; leaving it
	// blank makes Postgres reject the insert with invalid input syntax.
	convertPreciseToDecimal(transaction)
	return transaction.PreciseAmount
}

// LookupTransactionPrecision resolves a single transaction or a split whose
// legs share a precision. Callers settling money must handle lookup errors
// instead of assuming one minor unit per major unit.
func LookupTransactionPrecision(ctx context.Context, db *sql.DB, transactionID string) (float64, bool, error) {
	// Check cache first
	if precision, found := getCachedPrecision(transactionID); found {
		logrus.WithFields(logrus.Fields{
			"transaction_id": transactionID,
			"precision":      precision,
		}).Debug("cache hit for transaction precision")
		return precision, true, nil
	}

	var precision float64
	// First try to find precision by transaction_id
	query := `
		SELECT precision
		FROM blnk.transactions
		WHERE transaction_id = $1
		OR parent_transaction = $1
		ORDER BY (transaction_id = $1) DESC
		LIMIT 1`
	err := db.QueryRowContext(ctx, query, transactionID).Scan(&precision)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		logrus.WithError(err).WithField("transaction_id", transactionID).Error("error querying precision")
		return 0, false, err
	}
	if precision <= 0 { // Or any other validation for valid precision
		logrus.WithFields(logrus.Fields{
			"transaction_id": transactionID,
			"precision":      precision,
		}).Warn("invalid precision found in DB")
		return 0, false, nil // Treat invalid precision as not found for fallback logic
	}

	// Store in cache
	setCachedPrecision(transactionID, precision)
	logrus.WithFields(logrus.Fields{
		"transaction_id": transactionID,
		"precision":      precision,
	}).Debug("cache miss, fetched precision from DB and cached")
	return precision, true, nil
}

// ApplyPrecisionWithDBLookup attempts to fetch precision from the database
// and then applies it to the transaction. Falls back to transaction-defined
// precision or a default of 1 if DB lookup fails or precision is invalid.
func ApplyPrecisionWithDBLookup(transaction *Transaction, db *sql.DB) *big.Int {
	var dbPrecision float64
	var found bool
	var err error

	if db != nil && transaction.TransactionID != "" {
		dbPrecision, found, err = LookupTransactionPrecision(context.Background(), db, transaction.TransactionID)
		if err != nil {
			logrus.WithError(err).WithField("transaction_id", transaction.TransactionID).Warn("error fetching precision from DB, using local/default precision")
			// Fall through to use local or default precision
		}
	} else {
		logrus.Debug("DB connection or TransactionID is nil/empty; skipping DB lookup for precision")
	}

	if found && dbPrecision > 0 {
		transaction.Precision = dbPrecision
		logrus.WithFields(logrus.Fields{
			"transaction_id": transaction.TransactionID,
			"precision":      transaction.Precision,
		}).Debug("using precision from DB")
	} else {
		if transaction.Precision == 0 {
			logrus.WithField("transaction_id", transaction.TransactionID).Debug("precision not found in DB, defaulting to 1")
			transaction.Precision = 1
		} else {
			logrus.WithFields(logrus.Fields{
				"transaction_id": transaction.TransactionID,
				"precision":      transaction.Precision,
			}).Debug("precision not found in DB, using pre-set precision")
		}
	}

	return applyPrecisionLogic(transaction)
}

// convertPreciseToDecimal converts the precise integer amount to a decimal value
// by dividing by precision, storing the exact string representation
func convertPreciseToDecimal(transaction *Transaction) {
	// Use the decimal package for exact decimal arithmetic
	preciseAmountStr := transaction.PreciseAmount.String()
	preciseAmountDec, _ := decimal.NewFromString(preciseAmountStr)

	// Create decimal for precision
	precisionDec := decimal.NewFromFloat(transaction.Precision)

	// Keep enough decimal places to retain one minor unit. The default
	// division scale is 16, which rounds one unit at precision 1e18 to zero.
	// For non-terminating divisions, this also keeps the rounding error below
	// half a minor unit so the stored amount can recover the precise amount.
	decimalPlaces := max(int32(decimal.DivisionPrecision), int32(precisionDec.NumDigits())+precisionDec.Exponent())
	resultDec := preciseAmountDec.DivRound(precisionDec, decimalPlaces)

	// Store the exact string representation
	transaction.AmountString = resultDec.String()

	// Also store the float64 for backward compatibility
	// This may still have precision issues but is kept for existing code
	transaction.Amount, _ = resultDec.Float64()
}

// convertDecimalToPrecise converts a decimal amount to precise integer
// by multiplying by precision
func convertDecimalToPrecise(transaction *Transaction) *big.Int {
	// We should avoid float multiplication due to precision loss
	// Convert the components to strings first and use the decimal package

	// Using decimal package approach
	amountStr := strconv.FormatFloat(transaction.Amount, 'f', -1, 64)
	// Use the same decimal scale as JSON, PostgreSQL and the overdraft
	// calculation. Formatting with zero decimal places exposes the binary
	// approximation for large scales (1000000000000000100 becomes ...0128).
	precisionStr := strconv.FormatFloat(transaction.Precision, 'f', -1, 64)

	amountDec, _ := decimal.NewFromString(amountStr)
	precisionDec, _ := decimal.NewFromString(precisionStr)

	// Round to the nearest minor unit: an amount finer than the precision
	// (e.g. 1.005 at precision 100) would otherwise produce a non-integer
	// string that big.Int.SetString silently rejects, yielding zero.
	preciseAmount := amountDec.Mul(precisionDec).Round(0)

	// Convert to big.Int
	result := new(big.Int)
	result.SetString(preciseAmount.String(), 10)

	return result
}

// MonitorPreciseValue converts a monitor threshold into the minor units the
// ledger compares against, exactly as transaction amounts are converted:
// int64(0.29 * 100) truncates to 28. A missing precision means 1, which is how
// thresholds were compared before monitors had a precision at all.
func MonitorPreciseValue(value, precision float64) *big.Int {
	if precision == 0 {
		precision = 1
	}
	return convertDecimalToPrecise(&Transaction{Amount: value, Precision: precision})
}

// ValidateAmount is the exported ingest check used by QueueTransaction so
// zero/empty amounts never land on the queue.
func (transaction *Transaction) ValidateAmount() error {
	return transaction.validate()
}

// validate checks if the transaction has a positive amount.
//
// Amount is checked first, and unconditionally. PreciseAmount is derived from
// Amount x Precision and is set on every path that reaches here, so the
// PreciseAmount branch below always returns early — which left the Amount
// check unreachable in practice. A negative Amount paired with a negative
// Precision yields a positive PreciseAmount, so checking only the product
// silently accepted a transaction whose own recorded amount was negative.
func (transaction *Transaction) validate() error {
	if transaction.Amount < 0 {
		return errors.New("transaction amount must be positive")
	}
	if transaction.PreciseAmount != nil {
		if transaction.PreciseAmount.Sign() <= 0 {
			return errors.New("transaction precise amount must be positive")
		}
		return nil
	}
	if transaction.Amount <= 0 {
		return errors.New("transaction amount must be positive")
	}
	return nil
}

// UpdateBalances updates the balances for both the source and destination based on the transaction details.
// It ensures precision is applied and checks for overdraft before updating.
func UpdateBalances(transaction *Transaction, source, destination *Balance) error {
	if err := transaction.ValidateAmountPrecision(); err != nil {
		return err
	}

	// Apply precision to get precise amount
	transaction.PreciseAmount = ApplyPrecision(transaction)
	err := transaction.validate()
	if err != nil {
		return err
	}

	// Check if source has sufficient funds
	err = canProcessTransaction(transaction, source)
	if err != nil {
		return err
	}

	source.InitializeBalanceFields()
	destination.InitializeBalanceFields()

	// Update source balance with original precise amount
	source.addDebit(transaction.PreciseAmount, transaction.Inflight)
	source.computeBalance(transaction.Inflight)

	// Credit the destination the same precise amount that was debited from
	// the source. (A per-transaction FX rate was removed: it was unused in
	// practice and broke inflight commit, which credited the rated amount on
	// hold but the un-rated amount on commit.)
	destination.addCredit(transaction.PreciseAmount, transaction.Inflight)
	destination.computeBalance(transaction.Inflight)

	// The first posting fixes the precision each balance is held in.
	source.Precision, destination.Precision = transaction.Precision, transaction.Precision

	return nil
}

// CheckCondition checks if a balance meets the condition specified by a BalanceMonitor.
// It compares various balance fields (e.g., debit balance, credit balance) against the precise value.
func (bm *BalanceMonitor) CheckCondition(b *Balance) bool {
	switch bm.Condition.Field {
	case "debit_balance":
		return compare(b.DebitBalance, bm.Condition.Operator, bm.Condition.PreciseValue)
	case "credit_balance":
		return compare(b.CreditBalance, bm.Condition.Operator, bm.Condition.PreciseValue)
	case "balance":
		return compare(b.Balance, bm.Condition.Operator, bm.Condition.PreciseValue)
	case "inflight_debit_balance":
		return compare(b.InflightDebitBalance, bm.Condition.Operator, bm.Condition.PreciseValue)
	case "inflight_credit_balance":
		return compare(b.InflightCreditBalance, bm.Condition.Operator, bm.Condition.PreciseValue)
	case "inflight_balance":
		return compare(b.InflightBalance, bm.Condition.Operator, bm.Condition.PreciseValue)
	}
	return false
}

// ToInternalTransaction converts an ExternalTransaction to an InternalTransaction.
// This is useful when reconciling external transactions with internal records.
func (et *ExternalTransaction) ToInternalTransaction() *Transaction {
	return &Transaction{
		TransactionID: et.ID,
		Amount:        et.Amount,
		Reference:     et.Reference,
		Currency:      et.Currency,
		CreatedAt:     et.Date,
		Description:   et.Description,
	}
}
