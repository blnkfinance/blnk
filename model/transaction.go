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
package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var tracer = otel.Tracer("blnk.model.transaction")

type Distribution struct {
	Identifier          string `json:"identifier"`
	Distribution        string `json:"distribution"`                   // Can be a percentage (e.g., "10%"), a fixed amount (e.g., "100"), or "left"
	PreciseDistribution string `json:"precise_distribution,omitempty"` // Fixed amount in minor units (e.g., "1006" for 1006 cents)
	TransactionID       string `json:"transaction_id"`
}

// distributionState holds the shared state during distribution calculation
type distributionState struct {
	totalAmountDec  decimal.Decimal
	amountLeftDec   decimal.Decimal
	precisionDec    decimal.Decimal
	totalPercentage decimal.Decimal
	fixedTotalDec   decimal.Decimal
	fixedAmounts    map[string]decimal.Decimal
	percentAmounts  map[string]decimal.Decimal
	amounts         map[string]decimal.Decimal
	result          map[string]*big.Int
}

type Transaction struct {
	ID                 int64                  `json:"-"`
	PreciseAmount      *big.Int               `json:"precise_amount,omitempty"`
	Amount             float64                `json:"amount"`
	AmountString       string                 `json:"amount_string,omitempty"`
	Precision          float64                `json:"precision"`
	OverdraftLimit     float64                `json:"overdraft_limit"`
	TransactionID      string                 `json:"transaction_id"`
	ParentTransaction  string                 `json:"parent_transaction"`
	Source             string                 `json:"source,omitempty"`
	Destination        string                 `json:"destination,omitempty"`
	Reference          string                 `json:"reference"`
	Currency           string                 `json:"currency"`
	Description        string                 `json:"description,omitempty"`
	Status             string                 `json:"status"`
	Hash               string                 `json:"hash"`
	AllowOverdraft     bool                   `json:"allow_overdraft"`
	Inflight           bool                   `json:"inflight"`
	SkipBalanceUpdate  bool                   `json:"-"`
	SettlesHold        bool                   `json:"-"` // commits or voids the hold in ParentTransaction
	SkipQueue          bool                   `json:"skip_queue"`
	Atomic             bool                   `json:"atomic"`
	GroupIds           []string               `json:"-"`
	Sources            []Distribution         `json:"sources,omitempty"`
	Destinations       []Distribution         `json:"destinations,omitempty"`
	CreatedAt          time.Time              `json:"created_at"`
	EffectiveDate      *time.Time             `json:"effective_date,omitempty"`
	ScheduledFor       time.Time              `json:"scheduled_for,omitempty"`
	InflightExpiryDate time.Time              `json:"inflight_expiry_date,omitempty"`
	InflightCommitDate time.Time              `json:"inflight_commit_date,omitempty"`
	MetaData           map[string]interface{} `json:"meta_data,omitempty"`
}

func (transaction *Transaction) ToJSON() ([]byte, error) {
	_, span := tracer.Start(context.Background(), "ToJSON")
	defer span.End()

	data, err := json.Marshal(transaction)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	span.AddEvent("Transaction serialized to JSON")
	return data, nil
}

func PrecisionBankersRound(num float64, precision float64) float64 {
	// // For standard 2-decimal precision, use the original bankersRound
	// if precision == 100 {
	// 	return bankersRound(num)
	// }

	// Directly use the precision as the scale factor
	// This is more accurate than calculating decimal places with log10
	shifted := num * precision
	whole := math.Floor(shifted)
	fraction := shifted - whole

	// Apply banker's rounding logic (round half to even)
	if math.Abs(fraction-0.5) < 1e-10 {
		if math.Mod(whole, 2) == 0 {
			return whole / precision // Round down for even
		}
		return (whole + 1) / precision // Round up for odd
	}

	return math.Round(shifted) / precision
}

func (t *Transaction) GetEffectiveDate() time.Time {
	if t.EffectiveDate != nil {
		return *t.EffectiveDate
	}
	return t.CreatedAt // Fall back to CreatedAt for old records
}

// isLeftDistribution checks if a distribution is a "left" type
func (d *Distribution) isLeftDistribution() bool {
	return d.Distribution == "left" || d.PreciseDistribution == "left"
}

// isPercentageDistribution checks if a distribution is a percentage type
func (d *Distribution) isPercentageDistribution() bool {
	return strings.HasSuffix(d.Distribution, "%")
}

// processFixedDistributions handles the first pass: fixed amount distributions
func processFixedDistributions(distributions []Distribution, state *distributionState) error {
	for _, dist := range distributions {
		if dist.isLeftDistribution() || dist.isPercentageDistribution() {
			continue
		}

		fixedAmountDec, err := parseFixedAmount(dist, state.precisionDec)
		if err != nil {
			return err
		}
		// A negative share is added back to the "left" share, which then
		// moves more than the transaction amount.
		if fixedAmountDec.IsNegative() {
			return errors.New("distribution cannot be negative")
		}
		if fixedAmountDec.Cmp(state.amountLeftDec) > 0 {
			return errors.New("fixed amount exceeds remaining transaction amount")
		}

		state.fixedAmounts[dist.Identifier] = state.fixedAmounts[dist.Identifier].Add(fixedAmountDec)
		state.fixedTotalDec = state.fixedTotalDec.Add(fixedAmountDec)
		state.amountLeftDec = state.amountLeftDec.Sub(fixedAmountDec)
	}
	return nil
}

// parseFixedAmount parses a fixed amount from a distribution
func parseFixedAmount(dist Distribution, precisionDec decimal.Decimal) (decimal.Decimal, error) {
	if dist.PreciseDistribution != "" {
		preciseAmount, err := strconv.ParseInt(dist.PreciseDistribution, 10, 64)
		if err != nil {
			return decimal.Zero, errors.New("invalid precise_distribution format: must be an integer value in minor units")
		}
		return decimal.NewFromInt(preciseAmount), nil
	}

	if dist.Distribution != "" {
		fixedAmount, err := decimal.NewFromString(dist.Distribution)
		if err != nil {
			return decimal.Zero, errors.New("invalid fixed amount format")
		}
		minorUnits := fixedAmount.Mul(precisionDec)
		// A share that is not a whole number of minor units cannot be paid
		// exactly. Truncating it would move the difference to "left".
		if !minorUnits.Equal(minorUnits.Truncate(0)) {
			return decimal.Zero, errors.New("fixed distribution must be a whole number of minor units at this precision")
		}
		return minorUnits, nil
	}

	return decimal.Zero, nil
}

// processPercentageDistributions handles the second pass: percentage distributions
func processPercentageDistributions(distributions []Distribution, state *distributionState) error {
	for _, dist := range distributions {
		if dist.isLeftDistribution() || !dist.isPercentageDistribution() {
			continue
		}

		percentageStr := dist.Distribution[:len(dist.Distribution)-1]
		percentageDec, err := decimal.NewFromString(percentageStr)
		if err != nil {
			return errors.New("invalid percentage format")
		}

		// Otherwise ["150%", "-50%"] sums to 100% and passes
		// validateDistributions.
		if percentageDec.IsNegative() {
			return errors.New("distribution cannot be negative")
		}
		state.totalPercentage = state.totalPercentage.Add(percentageDec)

		// Dividing by 100 is an exact decimal shift, including percentages
		// smaller than decimal.DivisionPrecision permits. Keep fractional
		// minor units until all entries for a recipient have been combined.
		rawAmountDec := state.totalAmountDec.Mul(percentageDec).Shift(-2)
		state.percentAmounts[dist.Identifier] = state.percentAmounts[dist.Identifier].Add(rawAmountDec)
	}
	return nil
}

// validateDistributions checks that total distributions don't exceed limits
func validateDistributions(state *distributionState) error {
	hundredDec := decimal.NewFromInt(100)
	allocated := state.fixedTotalDec.Add(state.totalAmountDec.Mul(state.totalPercentage).Shift(-2))
	if state.totalPercentage.Cmp(hundredDec) > 0 || allocated.Cmp(state.totalAmountDec) > 0 {
		return errors.New("total distributions exceed 100% or total amount")
	}
	return nil
}

// findLargestDecimal finds the key with the largest decimal value
func findLargestDecimal(amounts map[string]decimal.Decimal) (string, decimal.Decimal) {
	var largestKey string
	var largestAmount decimal.Decimal
	for id, amount := range amounts {
		if amount.Cmp(largestAmount) > 0 || (amount.IsPositive() && amount.Equal(largestAmount) && id < largestKey) {
			largestAmount = amount
			largestKey = id
		}
	}
	return largestKey, largestAmount
}

// combineDistributions merges fixed and percentage amounts into the result
func combineDistributions(state *distributionState) {
	for id, amountDec := range state.fixedAmounts {
		state.amounts[id] = amountDec
	}

	for id, amountDec := range state.percentAmounts {
		state.amounts[id] = state.amounts[id].Add(amountDec)
		state.amountLeftDec = state.amountLeftDec.Sub(amountDec)
	}
}

// processLeftDistribution handles the "left" distribution type
func processLeftDistribution(distributions []Distribution, state *distributionState) error {
	foundLeft := false
	for _, dist := range distributions {
		if !dist.isLeftDistribution() {
			continue
		}

		if _, exists := state.amounts[dist.Identifier]; foundLeft || exists {
			return errors.New("multiple identifiers with 'left' distribution")
		}

		state.amounts[dist.Identifier] = state.amountLeftDec
		foundLeft = true
	}
	return nil
}

// balanceDistributions truncates recipient shares to minor units, then hands
// the residual out by largest remainder: one unit per share, largest
// fractional part first, ties in caller order. Any residual left after that
// (an under-allocated split with no "left") goes to the largest share.
func balanceDistributions(distributions []Distribution, state *distributionState) error {
	sumDec := decimal.Zero
	for id, amountDec := range state.amounts {
		amount := amountDec.BigInt()
		state.result[id] = amount
		sumDec = sumDec.Add(decimal.NewFromBigInt(amount, 0))
	}

	residual := state.totalAmountDec.Sub(sumDec)
	if residual.Sign() == 0 {
		return nil
	}

	_, largestAmount := findLargestDecimal(state.amounts)
	if !largestAmount.IsPositive() {
		return errors.New("positive transaction amount requires a positive distribution or 'left'")
	}

	type remainder struct {
		id   string
		frac decimal.Decimal
	}
	seen := make(map[string]bool, len(distributions))
	remainders := make([]remainder, 0, len(distributions))
	for _, dist := range distributions {
		if seen[dist.Identifier] {
			continue
		}
		seen[dist.Identifier] = true
		amountDec := state.amounts[dist.Identifier]
		if frac := amountDec.Sub(amountDec.Truncate(0)); frac.IsPositive() {
			remainders = append(remainders, remainder{id: dist.Identifier, frac: frac})
		}
	}
	sort.SliceStable(remainders, func(i, j int) bool {
		return remainders[i].frac.Cmp(remainders[j].frac) > 0
	})

	one := decimal.NewFromInt(1)
	for _, r := range remainders {
		if residual.Cmp(one) < 0 {
			break
		}
		state.result[r.id] = new(big.Int).Add(state.result[r.id], big.NewInt(1))
		residual = residual.Sub(one)
	}

	if residual.Sign() == 0 {
		return nil
	}
	for _, dist := range distributions {
		if state.amounts[dist.Identifier].Equal(largestAmount) {
			state.result[dist.Identifier] = new(big.Int).Add(state.result[dist.Identifier], residual.BigInt())
			break
		}
	}
	return nil
}

// CalculateDistributionsPrecise calculates distributions using big.Int for precision
func CalculateDistributionsPrecise(ctx context.Context, totalPreciseAmount *big.Int, distributions []Distribution, precision int64) (map[string]*big.Int, error) {
	_, span := tracer.Start(ctx, "CalculateDistributionsPrecise")
	defer span.End()

	if totalPreciseAmount == nil || totalPreciseAmount.Sign() < 0 {
		return nil, errors.New("total precise amount must be non-negative")
	}
	if precision <= 0 {
		return nil, errors.New("precision must be positive")
	}

	span.AddEvent("Starting precise distribution calculation", trace.WithAttributes(
		attribute.String("total_precise_amount", totalPreciseAmount.String()),
		attribute.Int("distribution.count", len(distributions)),
	))

	totalAmountDec := decimal.NewFromBigInt(totalPreciseAmount, 0)

	state := &distributionState{
		totalAmountDec: totalAmountDec,
		amountLeftDec:  totalAmountDec,
		precisionDec:   decimal.NewFromInt(precision),
		fixedAmounts:   make(map[string]decimal.Decimal),
		percentAmounts: make(map[string]decimal.Decimal),
		amounts:        make(map[string]decimal.Decimal),
		result:         handleZeroAmount(distributions),
	}

	if err := processFixedDistributions(distributions, state); err != nil {
		span.RecordError(err)
		return nil, err
	}

	if err := processPercentageDistributions(distributions, state); err != nil {
		span.RecordError(err)
		return nil, err
	}

	if err := validateDistributions(state); err != nil {
		span.RecordError(err)
		return nil, err
	}

	combineDistributions(state)

	if err := processLeftDistribution(distributions, state); err != nil {
		span.RecordError(err)
		return nil, err
	}

	if err := balanceDistributions(distributions, state); err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Precise distribution calculation completed")
	return state.result, nil
}

// handleZeroAmount returns zero amounts for all distributions when total is zero
func handleZeroAmount(distributions []Distribution) map[string]*big.Int {
	result := make(map[string]*big.Int)
	for _, dist := range distributions {
		result[dist.Identifier] = big.NewInt(0)
	}
	return result
}

// Function to integrate the new CalculateDistributionsPrecise into SplitTransaction
func (transaction *Transaction) SplitTransactionPrecise(ctx context.Context) ([]*Transaction, error) {
	ctx, span := tracer.Start(ctx, "SplitTransactionPrecise")
	defer span.End()

	var ds []Distribution
	if len(transaction.Sources) > 0 {
		ds = transaction.Sources
	} else if len(transaction.Destinations) > 0 {
		ds = transaction.Destinations
	}

	span.AddEvent("Starting precise distribution calculation", trace.WithAttributes(
		attribute.String("transaction.id", transaction.TransactionID),
		attribute.String("transaction.precise_amount", transaction.PreciseAmount.String()),
		attribute.Int("distribution.count", len(ds)),
	))

	// Use the same decimal scale persisted with the parent. A direct int64
	// cast can move minor units between a fixed leg and the remainder.
	precisionInt, err := strconv.ParseInt(strconv.FormatFloat(transaction.Precision, 'f', -1, 64), 10, 64)
	if err != nil {
		return nil, errors.New("split precision must be an integer within int64 range")
	}
	distributions, err := CalculateDistributionsPrecise(ctx, transaction.PreciseAmount, ds, precisionInt)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	// Walk the distributions in the order the caller supplied them rather than
	// ranging over the map CalculateDistributionsPrecise returns.
	//
	// Go randomises map iteration, and both the write-back below and the
	// reference suffix are positional, so map order decided which Distribution
	// entry received which leg's TransactionID. With two sources that was wrong
	// roughly a quarter of the time: the response told the caller that the
	// first source's leg was some transaction id that actually belonged to the
	// second. The "-1"/"-2" reference suffixes moved between identifiers the
	// same way, so the same split produced a different identifier-to-reference
	// mapping on each run.
	//
	// Iterating ds fixes both: leg n always belongs to ds[n], and every entry
	// is matched to its own amount by identifier instead of by position.
	var transactions []*Transaction
	counter := 1
	emitted := make(map[string]bool, len(ds))
	for _, d := range ds {
		// The distribution map is keyed by identifier, so repeating one
		// identifier yields a single merged amount. Emit it once; the extra
		// entries share that leg rather than duplicating the money.
		preciseAmount, ok := distributions[d.Identifier]
		if !ok || emitted[d.Identifier] {
			continue
		}
		emitted[d.Identifier] = true

		newTransaction := *transaction                               // Create a copy of the original transaction
		newTransaction.TransactionID = GenerateUUIDWithSuffix("txn") // Set the transaction ID
		newTransaction.PreciseAmount = preciseAmount                 // Set the precise amount based on the distribution

		// Convert PreciseAmount to Amount for backward compatibility
		convertPreciseToDecimal(&newTransaction)

		newTransaction.Hash = newTransaction.HashTxn()               // Set the transaction hash
		newTransaction.Sources = nil                                 // Clear the Sources slice
		newTransaction.Destinations = nil                            // Clear the Destinations slice
		newTransaction.ParentTransaction = transaction.TransactionID // Set the parent transaction ID

		// Attribute the leg to every entry naming this identifier, so a
		// repeated identifier does not leave one of its entries blank.
		if len(transaction.Sources) > 0 {
			newTransaction.Source = d.Identifier // Set the source
			for i := range transaction.Sources {
				if transaction.Sources[i].Identifier == d.Identifier {
					transaction.Sources[i].TransactionID = newTransaction.TransactionID
				}
			}
		} else if len(transaction.Destinations) > 0 {
			newTransaction.Destination = d.Identifier // Set the destination
			for i := range transaction.Destinations {
				if transaction.Destinations[i].Identifier == d.Identifier {
					transaction.Destinations[i].TransactionID = newTransaction.TransactionID
				}
			}
		}

		newTransaction.Reference = fmt.Sprintf("%s-%d", transaction.Reference, counter)
		counter++
		transactions = append(transactions, &newTransaction)

		span.AddEvent("Created new transaction", trace.WithAttributes(
			attribute.String("transaction.id", newTransaction.TransactionID),
			attribute.String("transaction.precise_amount", newTransaction.PreciseAmount.String()),
			attribute.String("transaction.source", newTransaction.Source),
			attribute.String("transaction.destination", newTransaction.Destination),
		))
	}

	span.AddEvent("Transaction split completed", trace.WithAttributes(
		attribute.Int("new_transactions.count", len(transactions)),
	))
	return transactions, nil
}

// BulkTransactionRequest encapsulates the data needed for a bulk transaction request.
type BulkTransactionRequest struct {
	Transactions []*Transaction `json:"transactions"`
	Inflight     bool           `json:"inflight"`
	Atomic       bool           `json:"atomic"`
	RunAsync     bool           `json:"run_async"`
	SkipQueue    bool           `json:"skip_queue"`
}

// BulkTransactionResult represents the outcome of a bulk transaction operation.
type BulkTransactionResult struct {
	BatchID          string `json:"batch_id"`
	Status           string `json:"status"` // e.g., "processing", "applied", "inflight", "failed"
	TransactionCount int    `json:"transaction_count,omitempty"`
	Error            string `json:"error,omitempty"`
}
