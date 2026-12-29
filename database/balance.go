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

package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/sirupsen/logrus"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/internal/filter"
	"github.com/blnkfinance/blnk/model"
)

const maxBalancesPerUpdateChunk = 1000

// balancePrecisionColumn selects the precision a balance is held in, or 0 when
// it is not stored. A balance last updated before the precision column existed
// has NULL there; fillLegacyPrecision then takes the precision of a transaction
// already applied to it. The lookup is not part of this query: correlated
// subqueries here made Postgres plan every balance read several times slower,
// even for balances whose precision is stored.
const balancePrecisionColumn = `COALESCE(precision, 0) AS precision`

// fillLegacyPrecision sets the precision of balances that were posted to before
// the precision column existed, from a transaction already applied to them, as
// the source when they have debits and otherwise as the destination. A balance
// with a stored precision, or one never posted to, is left as read.
func (d Datasource) fillLegacyPrecision(ctx context.Context, balances ...*model.Balance) error {
	for _, balance := range balances {
		if balance == nil || balance.Precision != 0 {
			continue
		}
		for _, side := range []struct {
			column  string
			amounts []*big.Int
		}{
			{"source", []*big.Int{balance.DebitBalance, balance.InflightDebitBalance}},
			{"destination", []*big.Int{balance.CreditBalance, balance.InflightCreditBalance}},
		} {
			if side.amounts[0].Sign() == 0 && side.amounts[1].Sign() == 0 {
				continue
			}
			var precision sql.NullInt64
			err := d.Conn.QueryRowContext(ctx, `SELECT t.precision FROM blnk.transactions t WHERE t.`+side.column+` = $1 AND t.status IN ('APPLIED', 'INFLIGHT') LIMIT 1`, balance.BalanceID).Scan(&precision)
			if err != nil && err != sql.ErrNoRows {
				return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to read balance precision", err)
			}
			if precision.Valid && precision.Int64 != 0 {
				balance.Precision = float64(precision.Int64)
				break
			}
		}
	}
	return nil
}

// Helper function to check if a slice contains a value.
func contains(slice []string, val string) bool {
	for _, s := range slice {
		if s == val {
			return true
		}
	}
	return false
}

// parseBigInt parses a string into a *big.Int, returning an error if parsing fails.
// This ensures we don't silently get nil values when database returns malformed data.
func parseBigInt(s string) (*big.Int, error) {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return nil, fmt.Errorf("invalid big.Int value: %q", s)
	}
	return n, nil
}

// Prepares a dynamic SQL query based on the fields to be included.
// This query fetches balance details, including optional joins for identity and ledger.
func prepareQueries(queryBuilder strings.Builder, include []string) string {
	var selectFields []string

	// Default fields for balances
	selectFields = append(selectFields,
		"b.balance_id", "b.balance", "b.credit_balance", "b.debit_balance",
		"b.currency", "b.ledger_id",
		"COALESCE(b.identity_id, '') as identity_id", "b.created_at", "b.meta_data", "b.inflight_balance", "b.inflight_credit_balance", "b.inflight_debit_balance", "b.version", "b.indicator", "b.track_fund_lineage", "COALESCE(b.allocation_strategy, 'FIFO') as allocation_strategy", balancePrecisionColumn)

	// Conditionally include identity fields
	if contains(include, "identity") {
		selectFields = append(selectFields,
			"i.identity_id", "i.first_name", "i.organization_name", "i.category", "i.last_name", "i.other_names",
			"i.gender", "i.dob", "i.email_address", "i.phone_number",
			"i.nationality", "i.street", "i.country", "i.state",
			"i.post_code", "i.city", "i.created_at")
	}

	// Conditionally include ledger fields
	if contains(include, "ledger") {
		selectFields = append(selectFields,
			"l.ledger_id", "l.name", "l.created_at")
	}

	// Construct the SQL query
	queryBuilder.WriteString("SELECT ")
	queryBuilder.WriteString(strings.Join(selectFields, ", "))
	queryBuilder.WriteString(`
        FROM (
            SELECT * FROM blnk.balances WHERE balance_id = $1
        ) AS b
    `)

	// Add optional joins for identity and ledger
	if contains(include, "identity") {
		queryBuilder.WriteString(`
            LEFT JOIN blnk.identity i ON b.identity_id = i.identity_id
        `)
	}
	if contains(include, "ledger") {
		queryBuilder.WriteString(`
            LEFT JOIN blnk.ledgers l ON b.ledger_id = l.ledger_id
        `)
	}

	return queryBuilder.String()
}

// joinedIdentity holds the identity columns selected by prepareQueries. They
// come from a LEFT JOIN, so every column is NULL when the balance has no identity.
type joinedIdentity struct {
	IdentityID, FirstName, OrganizationName, Category, LastName, OtherNames,
	Gender, EmailAddress, PhoneNumber, Nationality, Street, Country,
	State, PostCode, City sql.NullString
	DOB, CreatedAt sql.NullTime
}

// scanArgs returns scan destinations in the order prepareQueries selects the i.* columns.
func (j *joinedIdentity) scanArgs() []interface{} {
	return []interface{}{
		&j.IdentityID, &j.FirstName, &j.OrganizationName, &j.Category, &j.LastName,
		&j.OtherNames, &j.Gender, &j.DOB, &j.EmailAddress,
		&j.PhoneNumber, &j.Nationality, &j.Street, &j.Country,
		&j.State, &j.PostCode, &j.City, &j.CreatedAt,
	}
}

// toModel converts the joined columns to a model.Identity. It returns nil when the
// balance has no identity.
func (j *joinedIdentity) toModel() *model.Identity {
	if !j.IdentityID.Valid {
		return nil
	}
	return &model.Identity{
		IdentityID:       j.IdentityID.String,
		FirstName:        j.FirstName.String,
		OrganizationName: j.OrganizationName.String,
		Category:         j.Category.String,
		LastName:         j.LastName.String,
		OtherNames:       j.OtherNames.String,
		Gender:           j.Gender.String,
		DOB:              j.DOB.Time,
		EmailAddress:     j.EmailAddress.String,
		PhoneNumber:      j.PhoneNumber.String,
		Nationality:      j.Nationality.String,
		Street:           j.Street.String,
		Country:          j.Country.String,
		State:            j.State.String,
		PostCode:         j.PostCode.String,
		City:             j.City.String,
		CreatedAt:        j.CreatedAt.Time,
	}
}

// Scans a SQL row result and maps it into a Balance object, including optional identity and ledger data.
// Converts string representations of big.Int fields into actual big.Int objects.
func scanRow(row *sql.Row, include []string) (*model.Balance, error) {
	balance := &model.Balance{}
	var identity joinedIdentity
	ledger := &model.Ledger{}
	metaDataJSON := []byte{}

	// Temporary variables to hold string representations of big.Int fields
	var balanceStr, creditBalanceStr, debitBalanceStr, inflightBalanceStr, inflightCreditBalanceStr, inflightDebitBalanceStr string
	var indicator sql.NullString

	var scanArgs []interface{}
	// Add scan arguments for default balance fields
	scanArgs = append(scanArgs, &balance.BalanceID, &balanceStr, &creditBalanceStr,
		&debitBalanceStr, &balance.Currency, &balance.LedgerID, &balance.IdentityID, &balance.CreatedAt, &metaDataJSON,
		&inflightBalanceStr, &inflightCreditBalanceStr, &inflightDebitBalanceStr, &balance.Version, &indicator, &balance.TrackFundLineage, &balance.AllocationStrategy, &balance.Precision)

	// Conditionally scan for identity fields
	if contains(include, "identity") {
		scanArgs = append(scanArgs, identity.scanArgs()...)
	}

	// Conditionally scan for ledger fields
	if contains(include, "ledger") {
		scanArgs = append(scanArgs, &ledger.LedgerID, &ledger.Name, &ledger.CreatedAt)
	}

	err := row.Scan(scanArgs...)
	if err != nil {
		return nil, err
	}

	// Convert string representations to big.Int
	balance.Balance, err = parseBigInt(balanceStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse balance: %w", err)
	}
	balance.CreditBalance, err = parseBigInt(creditBalanceStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse credit_balance: %w", err)
	}
	balance.DebitBalance, err = parseBigInt(debitBalanceStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse debit_balance: %w", err)
	}
	balance.InflightBalance, err = parseBigInt(inflightBalanceStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse inflight_balance: %w", err)
	}
	balance.InflightCreditBalance, err = parseBigInt(inflightCreditBalanceStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse inflight_credit_balance: %w", err)
	}
	balance.InflightDebitBalance, err = parseBigInt(inflightDebitBalanceStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse inflight_debit_balance: %w", err)
	}

	// Handle null indicator field
	if indicator.Valid {
		balance.Indicator = indicator.String
	} else {
		balance.Indicator = ""
	}

	// Unmarshal metadata JSON
	err = json.Unmarshal(metaDataJSON, &balance.MetaData)
	if err != nil {
		return nil, err
	}

	// Attach identity and ledger objects if included
	if contains(include, "identity") {
		balance.Identity = identity.toModel()
	}
	if contains(include, "ledger") {
		balance.Ledger = ledger
	}

	return balance, nil
}

// CreateBalance inserts a new balance record into the `blnk.balances` table in the database.
// It handles the generation of a unique balance ID, default values for fields, and any necessary error handling.
//
// Parameters:
// - balance: A model.Balance object containing the balance information to be created.
//
// Returns:
// - model.Balance: The created balance with its ID and timestamp populated.
// - error: Returns an APIError in case of failures such as database conflicts or other issues.
func (d Datasource) CreateBalance(balance model.Balance) (model.Balance, error) {
	// Generate a unique balance ID and set the creation timestamp
	balance.BalanceID = model.GenerateUUIDWithSuffix("bln")
	balance.CreatedAt = time.Now()

	if err := insertBalance(context.Background(), d.Conn, &balance); err != nil {
		return model.Balance{}, err
	}
	return balance, nil
}

// insertBalance inserts one balance row on its own or as part of a database
// transaction.
func insertBalance(ctx context.Context, exec interface {
	ExecContext(context.Context, string, ...interface{}) (sql.Result, error)
}, balance *model.Balance) error {
	// Marshal metadata into JSON
	metaDataJSON, err := json.Marshal(balance.MetaData)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to marshal metadata", err)
	}

	// Handle nullable fields
	var identityID interface{} = balance.IdentityID
	if balance.IdentityID == "" {
		identityID = nil
	}

	var indicator interface{} = balance.Indicator
	if balance.Indicator == "" {
		indicator = nil
	}

	// Set default values for balance fields if they are nil
	if balance.Balance == nil {
		balance.Balance = big.NewInt(0)
	}
	if balance.CreditBalance == nil {
		balance.CreditBalance = big.NewInt(0)
	}
	if balance.DebitBalance == nil {
		balance.DebitBalance = big.NewInt(0)
	}
	if balance.InflightBalance == nil {
		balance.InflightBalance = big.NewInt(0)
	}
	if balance.InflightCreditBalance == nil {
		balance.InflightCreditBalance = big.NewInt(0)
	}
	if balance.InflightDebitBalance == nil {
		balance.InflightDebitBalance = big.NewInt(0)
	}

	// Default allocation strategy to FIFO if not set
	allocationStrategy := balance.AllocationStrategy
	if allocationStrategy == "" {
		allocationStrategy = "FIFO"
	}

	// Insert the balance into the database
	_, err = exec.ExecContext(ctx, `
		INSERT INTO blnk.balances (balance_id, balance, credit_balance, debit_balance, currency, ledger_id, identity_id, indicator, created_at, meta_data, track_fund_lineage, allocation_strategy)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`, balance.BalanceID, balance.Balance.String(), balance.CreditBalance.String(), balance.DebitBalance.String(), balance.Currency, balance.LedgerID, identityID, indicator, balance.CreatedAt, &metaDataJSON, balance.TrackFundLineage, allocationStrategy)
	if err != nil {
		// Handle specific PostgreSQL errors (e.g., unique or foreign key violations)
		pqErr, ok := err.(*pq.Error)
		if ok {
			switch pqErr.Code.Name() {
			case "unique_violation":
				if strings.Contains(pqErr.Message, "unique_indicator_currency") {
					return apierror.NewAPIError(apierror.ErrConflict, fmt.Sprintf("Balance already exists for indicator '%s' and '%s'", balance.Indicator, balance.Currency), err)
				}
				return apierror.NewAPIError(apierror.ErrConflict, fmt.Sprintf("Balance already exists: %s", balance.BalanceID), err)
			case "foreign_key_violation":
				return apierror.NewAPIError(apierror.ErrBadRequest, "Invalid ledger ID", err)
			default:
				return apierror.NewAPIError(apierror.ErrInternalServer, "Database error occurred", err)
			}
		}
		// Return a generic error if the specific type couldn't be determined
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to create balance", err)
	}

	return nil
}

// GetBalanceByID retrieves a balance by its ID from the database, along with optional related data such as identity or ledger, based on the `include` parameter.
// The method starts a transaction, executes the query, and processes the result.
//
// Parameters:
// - id: The unique ID of the balance to retrieve.
// - include: A slice of strings that specifies which related data to include in the result. Possible values include "identity" and "ledger".
// - withQueued: A boolean that specifies whether to include queued amounts in the result.
//
// Returns:
// - *model.Balance: A pointer to the retrieved Balance object.
// - error: Returns an APIError in case of errors such as database failures or if the balance is not found.
func (d Datasource) GetBalanceByID(id string, include []string, withQueued bool) (*model.Balance, error) {
	// Set a context with a 1-minute timeout
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Minute)
	defer cancel()

	// Prepare and execute the query. No explicit DB transaction is needed for
	// these independent reads; avoiding one keeps pool connections free.
	var queryBuilder strings.Builder
	query := prepareQueries(queryBuilder, include)
	row := d.Conn.QueryRowContext(ctx, query, id)

	// Scan the result into a Balance object
	balance, err := scanRow(row, include)
	if err != nil {
		if err == sql.ErrNoRows {
			// If no balance is found
			return nil, apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", id), err)
		} else {
			// Handle other errors
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan balance data", err)
		}
	}

	// Get queued amounts only if requested
	if withQueued {
		queuedDebit, queuedCredit, err := d.GetQueuedAmounts(ctx, id)
		if err != nil {
			return nil, err
		}
		balance.QueuedDebitBalance = queuedDebit
		balance.QueuedCreditBalance = queuedCredit
	}

	if err := d.fillLegacyPrecision(ctx, balance); err != nil {
		return nil, err
	}
	return balance, nil
}

// GetBalanceByIDLite retrieves a balance by its unique ID with a lighter set of fields.
// This version avoids loading additional related data like identity and ledger.
//
// Parameters:
// - id: The ID of the balance to retrieve.
//
// Returns:
// - *model.Balance: A pointer to the retrieved Balance object.
// - error: Returns an APIError in case of errors such as database failures or if the balance is not found.
func (d Datasource) GetBalanceByIDLite(id string) (*model.Balance, error) {
	// Execute the query
	row := d.Conn.QueryRowContext(context.Background(), `
       SELECT balance_id, indicator, currency, ledger_id, balance, credit_balance, debit_balance, inflight_balance, inflight_credit_balance, inflight_debit_balance, created_at, version, track_fund_lineage, COALESCE(allocation_strategy, 'FIFO') as allocation_strategy, COALESCE(identity_id, '') as identity_id, meta_data, `+balancePrecisionColumn+`
       FROM blnk.balances
       WHERE balance_id = $1
    `, id)

	balance, err := scanBalanceLite(row)
	if err != nil {
		var scanErr balanceLiteScanError
		if errors.As(err, &scanErr) {
			logrus.WithError(scanErr.err).Error("balance lite lookup failed")
			if scanErr.err == sql.ErrNoRows {
				return nil, apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", id), scanErr.err)
			}
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan balance data", scanErr.err)
		}
		return nil, err
	}
	if err := d.fillLegacyPrecision(context.Background(), balance); err != nil {
		return nil, err
	}
	return balance, nil
}

// GetBalancePairLite loads a transaction's source and destination balances in
// one round trip, with the same columns and errors as two GetBalanceByIDLite
// calls: when either is missing it returns the ErrBalNotFound API error for the
// source first, then the destination. Each balance is its own object, even when
// source and destination are the same balance.
func (d Datasource) GetBalancePairLite(ctx context.Context, sourceID, destinationID string) (*model.Balance, *model.Balance, error) {
	rows, err := d.Conn.QueryContext(ctx, `
       SELECT b.balance_id, b.indicator, b.currency, b.ledger_id, b.balance, b.credit_balance, b.debit_balance, b.inflight_balance, b.inflight_credit_balance, b.inflight_debit_balance, b.created_at, b.version, b.track_fund_lineage, COALESCE(b.allocation_strategy, 'FIFO') as allocation_strategy, COALESCE(b.identity_id, '') as identity_id, b.meta_data, `+balancePrecisionColumn+`,
              EXISTS (SELECT 1 FROM blnk.balance_monitors m WHERE m.balance_id = b.balance_id) AS has_monitors
       FROM blnk.balances b
       WHERE b.balance_id = ANY($1)
    `, pq.Array([]string{sourceID, destinationID}))
	if err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to query balances", err)
	}
	defer func() { _ = rows.Close() }()

	var source, destination *model.Balance
	for rows.Next() {
		var hasMonitors bool
		balance, err := scanBalanceLite(rows, &hasMonitors)
		if err != nil {
			var scanErr balanceLiteScanError
			if errors.As(err, &scanErr) {
				err = apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan balance data", scanErr.err)
			}
			return nil, nil, err
		}
		balance.MonitorsLoaded = true
		balance.HasMonitors = hasMonitors
		if balance.BalanceID == sourceID {
			source = balance
		}
		if balance.BalanceID == destinationID {
			if source == balance {
				copied := *balance
				copied.MetaData = cloneBalanceMetaData(balance.MetaData)
				balance = &copied
			}
			destination = balance
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan balance data", err)
	}
	_ = rows.Close()
	if source == nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", sourceID), sql.ErrNoRows)
	}
	if destination == nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", destinationID), sql.ErrNoRows)
	}
	if err := d.fillLegacyPrecision(ctx, source, destination); err != nil {
		return nil, nil, err
	}
	return source, destination, nil
}

// cloneBalanceMetaData returns a copy of a balance's metadata map, so two
// balance objects loaded from one row never share it.
func cloneBalanceMetaData(m map[string]interface{}) map[string]interface{} {
	if m == nil {
		return nil
	}
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// balanceLiteScanError is a failure of the row scan itself, as opposed to
// parsing the scanned values, so callers can map sql.ErrNoRows.
type balanceLiteScanError struct{ err error }

func (e balanceLiteScanError) Error() string { return e.err.Error() }
func (e balanceLiteScanError) Unwrap() error { return e.err }

// scanBalanceLite scans one row of the GetBalanceByIDLite column list.
func scanBalanceLite(row interface{ Scan(dest ...any) error }, extra ...any) (*model.Balance, error) {
	var balance model.Balance
	var balanceValue, creditBalanceValue, debitBalanceValue string
	var inflightBalanceValue, inflightCreditBalanceValue, inflightDebitBalanceValue string
	var indicator sql.NullString
	var allocationStrategy sql.NullString
	var metaDataJSON []byte
	dest := []any{&balance.BalanceID, &indicator, &balance.Currency, &balance.LedgerID,
		&balanceValue, &creditBalanceValue, &debitBalanceValue,
		&inflightBalanceValue, &inflightCreditBalanceValue, &inflightDebitBalanceValue,
		&balance.CreatedAt, &balance.Version, &balance.TrackFundLineage, &allocationStrategy,
		&balance.IdentityID, &metaDataJSON, &balance.Precision}
	if err := row.Scan(append(dest, extra...)...); err != nil {
		return nil, balanceLiteScanError{err}
	}
	if indicator.Valid {
		balance.Indicator = indicator.String
	}
	balance.AllocationStrategy = "FIFO"
	if allocationStrategy.Valid {
		balance.AllocationStrategy = allocationStrategy.String
	}
	var err error
	for _, f := range []struct {
		dst  **big.Int
		val  string
		name string
	}{
		{&balance.Balance, balanceValue, "balance"},
		{&balance.CreditBalance, creditBalanceValue, "credit_balance"},
		{&balance.DebitBalance, debitBalanceValue, "debit_balance"},
		{&balance.InflightBalance, inflightBalanceValue, "inflight_balance"},
		{&balance.InflightCreditBalance, inflightCreditBalanceValue, "inflight_credit_balance"},
		{&balance.InflightDebitBalance, inflightDebitBalanceValue, "inflight_debit_balance"},
	} {
		if *f.dst, err = parseBigInt(f.val); err != nil {
			return nil, fmt.Errorf("failed to parse %s: %w", f.name, err)
		}
	}
	if len(metaDataJSON) > 0 {
		if err := json.Unmarshal(metaDataJSON, &balance.MetaData); err != nil {
			return nil, fmt.Errorf("failed to parse meta_data: %w", err)
		}
	}
	return &balance, nil
}

// GetBalancesByIDsLite retrieves multiple balances by their IDs in a single query.
// Returns a map of balance_id to Balance for easy lookup.
// Balances that are not found are simply not included in the result map.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - ids []string: The list of balance IDs to retrieve.
//
// Returns:
// - map[string]*model.Balance: A map of balance_id to Balance.
// - error: Returns an error in case of database failures.
func (d Datasource) GetBalancesByIDsLite(ctx context.Context, ids []string) (map[string]*model.Balance, error) {
	if len(ids) == 0 {
		return make(map[string]*model.Balance), nil
	}

	rows, err := d.Conn.QueryContext(ctx, `
		SELECT balance_id, indicator, currency, ledger_id, balance, credit_balance, debit_balance, inflight_balance, inflight_credit_balance, inflight_debit_balance, created_at, version, track_fund_lineage, COALESCE(allocation_strategy, 'FIFO') as allocation_strategy, COALESCE(identity_id, '') as identity_id, `+balancePrecisionColumn+`
		FROM blnk.balances
		WHERE balance_id = ANY($1)
	`, pq.Array(ids))
	if err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to query balances", err)
	}
	defer func() { _ = rows.Close() }()

	result := make(map[string]*model.Balance)

	for rows.Next() {
		var balance model.Balance
		var balanceValue, creditBalanceValue, debitBalanceValue string
		var inflightBalanceValue, inflightCreditBalanceValue, inflightDebitBalanceValue string
		var indicator sql.NullString
		var allocationStrategy sql.NullString

		err := rows.Scan(
			&balance.BalanceID,
			&indicator,
			&balance.Currency,
			&balance.LedgerID,
			&balanceValue,
			&creditBalanceValue,
			&debitBalanceValue,
			&inflightBalanceValue,
			&inflightCreditBalanceValue,
			&inflightDebitBalanceValue,
			&balance.CreatedAt,
			&balance.Version,
			&balance.TrackFundLineage,
			&allocationStrategy,
			&balance.IdentityID,
			&balance.Precision,
		)
		if err != nil {
			logrus.WithError(err).Error("balance batch scan failed")
			continue
		}

		if indicator.Valid {
			balance.Indicator = indicator.String
		}
		if allocationStrategy.Valid {
			balance.AllocationStrategy = allocationStrategy.String
		} else {
			balance.AllocationStrategy = "FIFO"
		}

		// Parse big.Int values
		var parseErr error
		balance.Balance, parseErr = parseBigInt(balanceValue)
		if parseErr != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, fmt.Sprintf("balance %s: failed to parse balance", balance.BalanceID), parseErr)
		}
		balance.CreditBalance, parseErr = parseBigInt(creditBalanceValue)
		if parseErr != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, fmt.Sprintf("balance %s: failed to parse credit_balance", balance.BalanceID), parseErr)
		}
		balance.DebitBalance, parseErr = parseBigInt(debitBalanceValue)
		if parseErr != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, fmt.Sprintf("balance %s: failed to parse debit_balance", balance.BalanceID), parseErr)
		}
		balance.InflightBalance, parseErr = parseBigInt(inflightBalanceValue)
		if parseErr != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, fmt.Sprintf("balance %s: failed to parse inflight_balance", balance.BalanceID), parseErr)
		}
		balance.InflightCreditBalance, parseErr = parseBigInt(inflightCreditBalanceValue)
		if parseErr != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, fmt.Sprintf("balance %s: failed to parse inflight_credit_balance", balance.BalanceID), parseErr)
		}
		balance.InflightDebitBalance, parseErr = parseBigInt(inflightDebitBalanceValue)
		if parseErr != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, fmt.Sprintf("balance %s: failed to parse inflight_debit_balance", balance.BalanceID), parseErr)
		}

		result[balance.BalanceID] = &balance
	}

	if err = rows.Err(); err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error iterating over balances", err)
	}
	_ = rows.Close()

	var legacy []*model.Balance
	for _, balance := range result {
		if balance.Precision == 0 {
			legacy = append(legacy, balance)
		}
	}
	if err := d.fillLegacyPrecision(ctx, legacy...); err != nil {
		return nil, err
	}
	return result, nil
}

// GetBalanceByIndicator retrieves a balance from the database using the specified indicator and currency.
// The function scans the query result into a Balance object and converts various fields from int64 to big.Int.
// It returns the balance if found, or an error if the balance does not exist.
//
// Parameters:
// - indicator: A unique identifier associated with the balance (e.g., an account identifier).
// - currency: The currency in which the balance is denominated.
//
// Returns:
// - *model.Balance: The retrieved balance object or an empty Balance object if not found.
// - error: An error if any issues occur during the query execution or data retrieval.
func (d Datasource) GetBalanceByIndicator(indicator, currency string) (*model.Balance, error) {
	var balance model.Balance
	// Change to string variables to handle large numbers
	var balanceValue, creditBalanceValue, debitBalanceValue string
	var inflightBalanceValue, inflightCreditBalanceValue, inflightDebitBalanceValue string
	var allocationStrategy sql.NullString

	// Execute query to find the balance with the given indicator and currency
	row := d.Conn.QueryRowContext(context.Background(), `
       SELECT balance_id, indicator, currency, ledger_id, balance, credit_balance, debit_balance, inflight_balance, inflight_credit_balance, inflight_debit_balance, created_at, version, track_fund_lineage, COALESCE(allocation_strategy, 'FIFO') as allocation_strategy, COALESCE(identity_id, '') as identity_id, `+balancePrecisionColumn+`
       FROM blnk.balances
       WHERE indicator = $1 AND currency = $2
    `, indicator, currency)

	// Scan the result into the Balance object
	err := row.Scan(
		&balance.BalanceID,
		&balance.Indicator,
		&balance.Currency,
		&balance.LedgerID,
		&balanceValue,
		&creditBalanceValue,
		&debitBalanceValue,
		&inflightBalanceValue,
		&inflightCreditBalanceValue,
		&inflightDebitBalanceValue,
		&balance.CreatedAt,
		&balance.Version,
		&balance.TrackFundLineage,
		&allocationStrategy,
		&balance.IdentityID,
		&balance.Precision,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			// Handle the case where no balance was found with the given indicator and currency
			return &model.Balance{}, fmt.Errorf("balance with indicator '%s' not found", indicator)
		}
		// Return other types of errors, such as query execution failures
		return nil, err
	}

	// Handle null allocation_strategy field
	if allocationStrategy.Valid {
		balance.AllocationStrategy = allocationStrategy.String
	} else {
		balance.AllocationStrategy = "FIFO"
	}

	// Initialize big.Int values
	balance.Balance = new(big.Int)
	balance.CreditBalance = new(big.Int)
	balance.DebitBalance = new(big.Int)
	balance.InflightBalance = new(big.Int)
	balance.InflightCreditBalance = new(big.Int)
	balance.InflightDebitBalance = new(big.Int)

	// Parse string values to big.Int
	balance.Balance, err = parseBigInt(balanceValue)
	if err != nil {
		return nil, fmt.Errorf("failed to parse balance: %w", err)
	}
	balance.CreditBalance, err = parseBigInt(creditBalanceValue)
	if err != nil {
		return nil, fmt.Errorf("failed to parse credit_balance: %w", err)
	}
	balance.DebitBalance, err = parseBigInt(debitBalanceValue)
	if err != nil {
		return nil, fmt.Errorf("failed to parse debit_balance: %w", err)
	}
	balance.InflightBalance, err = parseBigInt(inflightBalanceValue)
	if err != nil {
		return nil, fmt.Errorf("failed to parse inflight_balance: %w", err)
	}
	balance.InflightCreditBalance, err = parseBigInt(inflightCreditBalanceValue)
	if err != nil {
		return nil, fmt.Errorf("failed to parse inflight_credit_balance: %w", err)
	}
	balance.InflightDebitBalance, err = parseBigInt(inflightDebitBalanceValue)
	if err != nil {
		return nil, fmt.Errorf("failed to parse inflight_debit_balance: %w", err)
	}

	// Return the populated Balance object
	if err := d.fillLegacyPrecision(context.Background(), &balance); err != nil {
		return nil, err
	}
	return &balance, nil
}

// GetAllBalances retrieves a limited set of balances from the database, up to 20 records.
// It processes each balance by scanning the query result, converting numerical fields to big.Int, and parsing metadata from JSON format.
// The function returns a slice of Balance objects or an error if any issues occur during the database query or data processing.
//
// Parameters:
// - limit: The maximum number of balances to return (e.g., 20).
// - offset: The offset to start fetching balances from (for pagination).
//
// Returns:
// - []model.Balance: A slice of Balance objects containing balance information such as balance amount, credit balance, debit balance, and metadata.
// - error: An error if any occurs during the query execution, data retrieval, or JSON parsing.
func (d Datasource) GetAllBalances(limit, offset int) ([]model.Balance, error) {
	var indicator sql.NullString
	rows, err := d.Conn.QueryContext(context.Background(), `
        SELECT balance_id, indicator, balance, credit_balance, debit_balance, inflight_balance, inflight_credit_balance, inflight_debit_balance, currency, ledger_id, COALESCE(identity_id, '') as identity_id, created_at, meta_data
        FROM blnk.balances
        ORDER BY created_at DESC
        LIMIT $1 OFFSET $2
    `, limit, offset)
	if err != nil {
		return nil, err
	}
	defer func(rows *sql.Rows) {
		err := rows.Close()
		if err != nil {
			logrus.WithError(err).Error("failed to close rows")
		}
	}(rows)

	var balances []model.Balance
	var balanceValue, creditBalanceValue, debitBalanceValue string
	var inflightBalanceValue, inflightCreditBalanceValue, inflightDebitBalanceValue string

	for rows.Next() {
		balance := model.Balance{}
		var metaDataJSON []byte

		err = rows.Scan(
			&balance.BalanceID,
			&indicator,
			&balanceValue,
			&creditBalanceValue,
			&debitBalanceValue,
			&inflightBalanceValue,
			&inflightCreditBalanceValue,
			&inflightDebitBalanceValue,
			&balance.Currency,
			&balance.LedgerID,
			&balance.IdentityID,
			&balance.CreatedAt,
			&metaDataJSON,
		)
		if err != nil {
			return nil, err
		}

		if indicator.Valid {
			balance.Indicator = indicator.String
		} else {
			balance.Indicator = ""
		}

		balance.Balance, err = parseBigInt(balanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse balance: %w", err)
		}
		balance.CreditBalance, err = parseBigInt(creditBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse credit_balance: %w", err)
		}
		balance.DebitBalance, err = parseBigInt(debitBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse debit_balance: %w", err)
		}
		balance.InflightBalance, err = parseBigInt(inflightBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse inflight_balance: %w", err)
		}
		balance.InflightCreditBalance, err = parseBigInt(inflightCreditBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse inflight_credit_balance: %w", err)
		}
		balance.InflightDebitBalance, err = parseBigInt(inflightDebitBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse inflight_debit_balance: %w", err)
		}

		err = json.Unmarshal(metaDataJSON, &balance.MetaData)
		if err != nil {
			return nil, err
		}

		balances = append(balances, balance)
	}

	return balances, nil
}

// GetSourceDestination retrieves balances for both the source and destination by their IDs.
// It queries the database using a stored procedure `blnk.get_balances_by_id`, which takes the sourceId and destinationId as inputs.
// The function processes each balance, converting balance fields to big.Int and parsing the metadata from JSON format.
// It returns a slice of pointers to Balance objects or an error if any issues occur during the query or data processing.
//
// Parameters:
// - sourceId: The ID of the source balance to retrieve.
// - destinationId: The ID of the destination balance to retrieve.
//
// Returns:
// - []*model.Balance: A slice of pointers to Balance objects containing the source and destination balances with their details such as balance amount, credit balance, debit balance, and metadata.
// - error: An error if any occurs during the query execution, data retrieval, or JSON parsing.
func (d Datasource) GetSourceDestination(sourceId, destinationId string) ([]*model.Balance, error) {
	// Execute SQL query to select balances for source and destination using a stored procedure
	rows, err := d.Conn.QueryContext(context.Background(), `
		SELECT balance_id, balance, credit_balance, debit_balance, currency, ledger_id, created_at, meta_data
		FROM blnk.balances
		WHERE balance_id IN ($1, $2)
	`, sourceId, destinationId)
	if err != nil {
		// Return an error if the query execution fails
		return nil, err
	}
	defer func(rows *sql.Rows) {
		// Ensure the rows are closed after the query is completed
		err := rows.Close()
		if err != nil {
			logrus.WithError(err).Error("failed to close rows") // Log any error that occurs while closing the rows
		}
	}(rows)

	// Slice to store the retrieved balances
	var balances []*model.Balance

	// Iterate through the result set and scan each row into a Balance object
	for rows.Next() {
		balance := model.Balance{}
		var balanceValue, creditBalanceValue, debitBalanceValue string
		var metaDataJSON []byte

		// Scan the values from the current row into the balance object and temporary variables
		err = rows.Scan(
			&balance.BalanceID,
			&balanceValue,
			&creditBalanceValue,
			&debitBalanceValue,
			&balance.Currency,
			&balance.LedgerID,
			&balance.CreatedAt,
			&metaDataJSON,
		)
		if err != nil {
			// Return an error if scanning the row fails
			return nil, err
		}

		// Parse string values to big.Int
		balance.Balance, err = parseBigInt(balanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse balance: %w", err)
		}
		balance.CreditBalance, err = parseBigInt(creditBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse credit balance: %w", err)
		}
		balance.DebitBalance, err = parseBigInt(debitBalanceValue)
		if err != nil {
			return nil, fmt.Errorf("failed to parse debit balance: %w", err)
		}

		// Parse the metadata JSON into the MetaData map field (may be NULL)
		if len(metaDataJSON) > 0 {
			err = json.Unmarshal(metaDataJSON, &balance.MetaData)
			if err != nil {
				// Return an error if JSON parsing fails
				return nil, err
			}
		}

		// Append the balance to the slice of balances
		balances = append(balances, &balance)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Return the slice of balances containing the source and destination balances
	return balances, nil
}

// UpdateBalances updates both the source and destination balances in a single transaction.
// The function begins a database transaction, updates the balances, and commits the transaction if all updates succeed.
// In case of any failure, the transaction is rolled back to ensure data integrity.
//
// Parameters:
// - ctx: The context to manage the lifecycle of the transaction.
// - sourceBalance: A pointer to the source balance object that needs to be updated.
// - destinationBalance: A pointer to the destination balance object that needs to be updated.
//
// Returns:
// - error: Returns an error if there is a failure to start the transaction, update any of the balances, or commit the transaction.
func (d Datasource) UpdateBalances(ctx context.Context, sourceBalance, destinationBalance *model.Balance) error {
	// Begin a new transaction
	tx, err := d.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelDefault})
	if err != nil {
		// Return an error if the transaction cannot be initiated
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to begin transaction", err)
	}

	// Ensure that the transaction is rolled back if an error occurs during execution
	defer func(tx *sql.Tx) {
		_ = tx.Rollback()
	}(tx)

	// Update both balances in one statement
	if err := updateBalancePair(ctx, tx, sourceBalance, destinationBalance); err != nil {
		return err
	}

	// Commit the transaction if both updates succeed
	if err := tx.Commit(); err != nil {
		// Return an error if the commit fails
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to commit transaction", err)
	}

	// Return nil if the transaction was successful
	return nil
}

// updateBalance updates a balance entry in the database.
// This function handles the logic of updating all balance-related fields while ensuring data consistency using optimistic locking.
// The version field is incremented after a successful update to maintain control over concurrent modifications.
//
// Parameters:
// - ctx: The context for managing the operation's lifecycle and cancellation.
// - tx: The database transaction in which the update is performed.
// - balance: A pointer to the balance object containing the updated balance information.
//
// Returns:
// - error: Returns an error if the update operation fails at any point, including issues with metadata marshalling, query execution, or optimistic locking.
func updateBalance(ctx context.Context, tx *sql.Tx, balance *model.Balance) error {
	// currency is omitted. It is part of unique_indicator_currency, and the BEFORE UPDATE
	// trigger makes Postgres lock the row FOR UPDATE whenever a key column is named in
	// SET. That lock deadlocks with the FOR KEY SHARE taken by transaction inserts.
	query := `
        UPDATE blnk.balances
        SET balance = $2, credit_balance = $3, debit_balance = $4, inflight_balance = $5, inflight_credit_balance = $6, inflight_debit_balance = $7, ledger_id = $8, created_at = $9, version = version + 1, precision = COALESCE(precision, NULLIF($11::bigint, 0))
        WHERE balance_id = $1 AND version = $10
    `

	// Execute the update query within the provided transaction context
	result, err := tx.ExecContext(ctx, query, balance.BalanceID, balance.Balance.String(), balance.CreditBalance.String(), balance.DebitBalance.String(), balance.InflightBalance.String(), balance.InflightCreditBalance.String(), balance.InflightDebitBalance.String(), balance.LedgerID, balance.CreatedAt, balance.Version, int64(balance.Precision))
	if err != nil {
		// Return an error if the query execution fails
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to update balance", err)
	}

	// Check if any rows were affected by the update
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		// Return an error if unable to get affected rows
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get rows affected", err)
	}

	// If no rows were updated, return an optimistic locking error
	if rowsAffected == 0 {
		return apierror.NewAPIError(apierror.ErrConflict, fmt.Sprintf("Optimistic locking failure: balance with ID '%s' may have been updated or deleted by another transaction", balance.BalanceID), nil)
	}

	// Increment the version number after a successful update
	balance.Version++

	// Return nil indicating a successful update
	return nil
}

// updateBalancePair writes the source and destination balances of one
// transaction with a single UPDATE, using the same optimistic version check as
// updateBalance. The rows are listed in balance_id order so two transactions
// over the same pair always lock the rows in the same order. A transaction
// whose source and destination are the same balance keeps the two sequential
// updates, since the second one has to see the first one's version.
func updateBalancePair(ctx context.Context, tx *sql.Tx, sourceBalance, destinationBalance *model.Balance) error {
	if sourceBalance == nil || destinationBalance == nil || sourceBalance.BalanceID == destinationBalance.BalanceID {
		if err := updateBalance(ctx, tx, sourceBalance); err != nil {
			return err
		}
		return updateBalance(ctx, tx, destinationBalance)
	}
	pair := []*model.Balance{sourceBalance, destinationBalance}
	if destinationBalance.BalanceID < sourceBalance.BalanceID {
		pair[0], pair[1] = destinationBalance, sourceBalance
	}
	if err := updateBalanceChunk(ctx, tx, pair); err != nil {
		return err
	}
	sourceBalance.Version++
	destinationBalance.Version++
	return nil
}

func updateBalanceSet(ctx context.Context, tx *sql.Tx, balances []*model.Balance) error {
	seen := make(map[string]struct{}, len(balances))
	uniqueBalances := make([]*model.Balance, 0, len(balances))
	for _, balance := range balances {
		if balance == nil || balance.BalanceID == "" {
			continue
		}
		if _, ok := seen[balance.BalanceID]; ok {
			continue
		}
		seen[balance.BalanceID] = struct{}{}
		uniqueBalances = append(uniqueBalances, balance)
	}

	if len(uniqueBalances) == 0 {
		return nil
	}

	for start := 0; start < len(uniqueBalances); start += maxBalancesPerUpdateChunk {
		end := start + maxBalancesPerUpdateChunk
		if end > len(uniqueBalances) {
			end = len(uniqueBalances)
		}

		if err := updateBalanceChunk(ctx, tx, uniqueBalances[start:end]); err != nil {
			return err
		}
	}

	for _, balance := range uniqueBalances {
		balance.Version++
	}

	return nil
}

func updateBalanceChunk(ctx context.Context, tx *sql.Tx, balances []*model.Balance) error {
	if len(balances) == 0 {
		return nil
	}

	var query strings.Builder
	// currency stays out of SET for the same row-lock reason as updateBalance.
	query.WriteString(`
		UPDATE blnk.balances AS b
		SET balance = v.balance,
		    credit_balance = v.credit_balance,
		    debit_balance = v.debit_balance,
		    inflight_balance = v.inflight_balance,
		    inflight_credit_balance = v.inflight_credit_balance,
		    inflight_debit_balance = v.inflight_debit_balance,
		    ledger_id = v.ledger_id,
		    created_at = v.created_at,
		    version = b.version + 1,
		    precision = COALESCE(b.precision, NULLIF(v.precision, 0))
		FROM (VALUES
	`)

	args := make([]interface{}, 0, len(balances)*11)
	for i, balance := range balances {
		if i > 0 {
			query.WriteString(",")
		}
		base := i*11 + 1
		fmt.Fprintf(&query,
			"($%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d)",
			base,
			base+1,
			base+2,
			base+3,
			base+4,
			base+5,
			base+6,
			base+7,
			base+8,
			base+9,
			base+10,
		)
		args = append(args,
			balance.BalanceID,
			balance.Balance.String(),
			balance.CreditBalance.String(),
			balance.DebitBalance.String(),
			balance.InflightBalance.String(),
			balance.InflightCreditBalance.String(),
			balance.InflightDebitBalance.String(),
			balance.LedgerID,
			balance.CreatedAt,
			balance.Version,
			int64(balance.Precision),
		)
	}

	query.WriteString(`
		) AS raw(
			balance_id,
			balance,
			credit_balance,
			debit_balance,
			inflight_balance,
			inflight_credit_balance,
			inflight_debit_balance,
			ledger_id,
			created_at,
			expected_version,
			precision
		)
		CROSS JOIN LATERAL (
			SELECT
				raw.balance_id::text AS balance_id,
				raw.balance::numeric AS balance,
				raw.credit_balance::numeric AS credit_balance,
				raw.debit_balance::numeric AS debit_balance,
				raw.inflight_balance::numeric AS inflight_balance,
				raw.inflight_credit_balance::numeric AS inflight_credit_balance,
				raw.inflight_debit_balance::numeric AS inflight_debit_balance,
				raw.ledger_id::text AS ledger_id,
				raw.created_at::timestamp AS created_at,
				raw.expected_version::integer AS expected_version,
				raw.precision::bigint AS precision
		) AS v
		WHERE b.balance_id = v.balance_id
		  AND b.version = v.expected_version
		RETURNING b.balance_id
	`)

	rows, err := tx.QueryContext(ctx, query.String(), args...)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to update balance set", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	updated := make(map[string]struct{}, len(balances))
	for rows.Next() {
		var balanceID string
		if err := rows.Scan(&balanceID); err != nil {
			return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan updated balance", err)
		}
		updated[balanceID] = struct{}{}
	}

	if err := rows.Err(); err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed while iterating updated balances", err)
	}

	for _, balance := range balances {
		if _, ok := updated[balance.BalanceID]; !ok {
			return apierror.NewAPIError(apierror.ErrConflict, fmt.Sprintf("Optimistic locking failure: balance with ID '%s' may have been updated or deleted by another transaction", balance.BalanceID), nil)
		}
	}

	return nil
}

// UpdateBalance updates an existing balance entry in the database.
// This method takes a balance object and updates the corresponding fields in the database, based on the provided balance ID.
// It handles both the balance data and the associated metadata.
//
// Parameters:
// - balance: A pointer to the balance object containing the updated balance information. This includes fields such as `balance`, `credit_balance`, `debit_balance`, `currency`, and `meta_data`.
//
// Returns:
// - error: If the update operation encounters an error, such as a database failure or if the balance ID is not found, an `APIError` is returned.
func (d Datasource) UpdateBalance(balance *model.Balance) error {
	// Marshal the MetaData into JSON format
	metaDataJSON, err := json.Marshal(balance.MetaData)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to marshal metadata", err)
	}

	// Execute the SQL query to update the balance in the database
	result, err := d.Conn.ExecContext(context.Background(), `
		UPDATE blnk.balances
		SET balance = $2, credit_balance = $3, debit_balance = $4, currency = $5, ledger_id = $6, created_at = $7, meta_data = $8
		WHERE balance_id = $1
	`, balance.BalanceID, balance.Balance.String(), balance.CreditBalance.String(), balance.DebitBalance.String(), balance.Currency, balance.LedgerID, balance.CreatedAt, metaDataJSON)
	// Handle SQL execution errors
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to update balance", err)
	}

	// Check if any rows were affected by the update
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get rows affected", err)
	}

	// If no rows were updated, return a not-found error
	if rowsAffected == 0 {
		return apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", balance.BalanceID), nil)
	}

	// Return nil indicating a successful update
	return nil
}

// CreateMonitor creates a new BalanceMonitor record in the database.
// This function generates a unique MonitorID for the monitor, sets the creation timestamp,
// and inserts the monitor's data into the `blnk.balance_monitors` table.
//
// Parameters:
//   - monitor: A model.BalanceMonitor object containing details of the monitor to be created.
//     It includes fields like balance ID, field to monitor, operator, value, precision, precise_value, description, callback URL, etc.
//
// Returns:
// - model.BalanceMonitor: The newly created BalanceMonitor object with updated MonitorID and CreatedAt timestamp.
// - error: If any errors occur during the creation process, an `APIError` is returned.
func (d Datasource) CreateMonitor(monitor model.BalanceMonitor) (model.BalanceMonitor, error) {
	// Generate a unique MonitorID and set the current timestamp for CreatedAt
	monitor.MonitorID = model.GenerateUUIDWithSuffix("mon")
	monitor.CreatedAt = time.Now()

	// If PreciseValue is nil, initialize it to 0
	if monitor.Condition.PreciseValue == nil {
		monitor.Condition.PreciseValue = big.NewInt(0)
	}

	trigger, err := model.NormalizeTrigger(monitor.Trigger)
	if err != nil {
		return model.BalanceMonitor{}, apierror.NewAPIError(apierror.ErrBadRequest, err.Error(), err)
	}
	monitor.Trigger = trigger

	// Insert the monitor data into the balance_monitors table
	_, err = d.Conn.ExecContext(context.Background(), `
		INSERT INTO blnk.balance_monitors (monitor_id, balance_id, field, operator, value, precision, precise_value, description, call_back_url, created_at, trigger_type)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, monitor.MonitorID, monitor.BalanceID, monitor.Condition.Field, monitor.Condition.Operator, monitor.Condition.Value, monitor.Condition.Precision, monitor.Condition.PreciseValue.String(), monitor.Description, monitor.CallBackURL, monitor.CreatedAt, monitor.Trigger)
	// Handle database errors
	if err != nil {
		pqErr, ok := err.(*pq.Error)
		if ok {
			// Handle unique violation error
			switch pqErr.Code.Name() {
			case "unique_violation":
				return model.BalanceMonitor{}, apierror.NewAPIError(apierror.ErrConflict, "Monitor with this ID already exists", err)
			// Handle foreign key violation error
			case "foreign_key_violation":
				return model.BalanceMonitor{}, apierror.NewAPIError(apierror.ErrBadRequest, "Invalid balance ID", err)
			// Handle other database errors
			default:
				return model.BalanceMonitor{}, apierror.NewAPIError(apierror.ErrInternalServer, "Database error occurred", err)
			}
		}
		// Return a generic internal server error if no specific error is matched
		return model.BalanceMonitor{}, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to create monitor", err)
	}

	resolveMonitorState(&monitor, false)

	// Return the successfully created BalanceMonitor object
	return monitor, nil
}

// GetMonitorByID retrieves a BalanceMonitor by its unique MonitorID from the database.
// It queries the `blnk.balance_monitors` table and maps the result into a model.BalanceMonitor object.
//
// Parameters:
// - id: The MonitorID of the monitor to retrieve.
//
// Returns:
// - *model.BalanceMonitor: A pointer to the BalanceMonitor object if found.
// - error: If the monitor is not found or if any errors occur during the query, an `APIError` is returned.
func (d Datasource) GetMonitorByID(id string) (*model.BalanceMonitor, error) {
	var precision sql.NullFloat64
	var preciseValue sql.NullInt64
	var description, callBackURL sql.NullString
	var conditionState bool

	// Query the database to get the monitor details by MonitorID
	row := d.Conn.QueryRowContext(context.Background(), `
		SELECT monitor_id, balance_id, field, operator, value, precision, precise_value, description, call_back_url, created_at, trigger_type, condition_state
		FROM blnk.balance_monitors WHERE monitor_id = $1
	`, id)

	// Initialize an empty BalanceMonitor object
	monitor := &model.BalanceMonitor{}
	// Initialize an empty AlertCondition object (part of the monitor)
	condition := &model.AlertCondition{}

	// Scan the result into the monitor and condition fields
	err := row.Scan(&monitor.MonitorID, &monitor.BalanceID, &condition.Field, &condition.Operator, &condition.Value, &precision, &preciseValue, &description, &callBackURL, &monitor.CreatedAt, &monitor.Trigger, &conditionState)
	if err != nil {
		// Handle the case where the monitor with the specified ID is not found
		if err == sql.ErrNoRows {
			return nil, apierror.NewAPIError(apierror.ErrBalMonitorNotFound, fmt.Sprintf("Monitor with ID '%s' not found", id), err)
		}
		// Return an internal server error for other query issues
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve monitor", err)
	}

	monitor.Description = nullableString(description)
	monitor.CallBackURL = nullableString(callBackURL)
	monitor.Condition = *condition
	resolveMonitorThreshold(&monitor.Condition, precision, preciseValue)
	resolveMonitorState(monitor, conditionState)

	// Return the populated BalanceMonitor object
	return monitor, nil
}

// GetAllMonitors retrieves all balance monitors from the database.
// It queries the `blnk.balance_monitors` table and returns a list of all monitors.
//
// Returns:
// - []model.BalanceMonitor: A slice of BalanceMonitor objects if the query is successful.
// - error: If an error occurs during the query or while scanning the result set, an `APIError` is returned.
func (d Datasource) GetAllMonitors() ([]model.BalanceMonitor, error) {
	// Query the database for all balance monitors
	rows, err := d.Conn.QueryContext(context.Background(), `
		SELECT monitor_id, balance_id, field, operator, value, description, call_back_url, created_at, precision, precise_value, trigger_type, condition_state
		FROM blnk.balance_monitors
	`)
	if err != nil {
		// Return an internal server error if the query fails
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve monitors", err)
	}
	defer func() { _ = rows.Close() }() // Ensure rows are closed after processing

	// Initialize an empty slice to store the retrieved monitors
	var monitors []model.BalanceMonitor

	// Iterate through each row in the result set
	for rows.Next() {
		var precision sql.NullFloat64
		var preciseValue sql.NullInt64
		var description, callBackURL sql.NullString
		var conditionState bool
		monitor := model.BalanceMonitor{}   // Create an empty BalanceMonitor object
		condition := model.AlertCondition{} // Create an empty AlertCondition object (part of the monitor)

		// Scan the row into the monitor and condition fields
		err = rows.Scan(&monitor.MonitorID, &monitor.BalanceID, &condition.Field, &condition.Operator, &condition.Value, &description, &callBackURL, &monitor.CreatedAt, &precision, &preciseValue, &monitor.Trigger, &conditionState)
		if err != nil {
			// Return an error if scanning fails
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan monitor data", err)
		}

		// Assign the scanned AlertCondition to the monitor
		monitor.Description = nullableString(description)
		monitor.CallBackURL = nullableString(callBackURL)
		monitor.Condition = condition
		resolveMonitorThreshold(&monitor.Condition, precision, preciseValue)
		resolveMonitorState(&monitor, conditionState)

		// Append the monitor to the slice
		monitors = append(monitors, monitor)
	}

	// Check for errors encountered during iteration
	if err = rows.Err(); err != nil {
		// Return an error if there were issues iterating over the result set
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error occurred while iterating over monitors", err)
	}

	// Return the slice of monitors
	return monitors, nil
}

// GetBalanceMonitors retrieves all balance monitors associated with a specific balance ID from the database.
// It queries the `blnk.balance_monitors` table to find all monitors linked to the provided `balanceID`.
//
// Parameters:
// - balanceID: The ID of the balance for which monitors are being retrieved.
//
// Returns:
// - []model.BalanceMonitor: A slice of BalanceMonitor objects associated with the balance ID.
// - error: If an error occurs during the query or while scanning the result set, an `APIError` is returned.
func (d Datasource) GetBalanceMonitors(balanceID string) ([]model.BalanceMonitor, error) {
	// Query the database for monitors associated with the given balance ID
	rows, err := d.Conn.QueryContext(context.Background(), `
		SELECT monitor_id, balance_id, field, operator, value, description, call_back_url, created_at, precision, precise_value, trigger_type, condition_state
		FROM blnk.balance_monitors WHERE balance_id = $1
	`, balanceID)
	if err != nil {
		// Return an internal server error if the query fails
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve balance monitors", err)
	}
	defer func() { _ = rows.Close() }() // Ensure rows are closed after processing

	// Initialize an empty slice to store the retrieved monitors
	var monitors []model.BalanceMonitor

	// Iterate through each row in the result set
	for rows.Next() {
		var precision sql.NullFloat64
		var preciseValue sql.NullInt64
		var description, callBackURL sql.NullString
		var conditionState bool
		monitor := model.BalanceMonitor{}   // Create an empty BalanceMonitor object
		condition := model.AlertCondition{} // Create an empty AlertCondition object (part of the monitor)

		// Scan the row into the monitor and condition fields
		err = rows.Scan(&monitor.MonitorID, &monitor.BalanceID, &condition.Field, &condition.Operator, &condition.Value, &description, &callBackURL, &monitor.CreatedAt, &precision, &preciseValue, &monitor.Trigger, &conditionState)
		if err != nil {
			// Return an error if scanning fails
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan monitor data", err)
		}

		// Assign the scanned AlertCondition to the monitor
		monitor.Description = nullableString(description)
		monitor.CallBackURL = nullableString(callBackURL)
		monitor.Condition = condition
		resolveMonitorThreshold(&monitor.Condition, precision, preciseValue)
		resolveMonitorState(&monitor, conditionState)

		// Append the monitor to the slice
		monitors = append(monitors, monitor)
	}

	// Check for errors encountered during iteration
	if err = rows.Err(); err != nil {
		// Return an error if there were issues iterating over the result set
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error occurred while iterating over balance monitors", err)
	}

	// Return the slice of monitors
	return monitors, nil
}

// resolveMonitorThreshold fills a scanned condition's precision fields. Rows
// written before the precision migration have NULL precise_value; reading that
// as 0 turned "balance > 500" into "balance > 0", so it is derived from value.
func resolveMonitorThreshold(condition *model.AlertCondition, precision sql.NullFloat64, preciseValue sql.NullInt64) {
	condition.Precision = precision.Float64
	if preciseValue.Valid {
		condition.PreciseValue = big.NewInt(preciseValue.Int64)
		return
	}
	condition.PreciseValue = model.MonitorPreciseValue(condition.Value, condition.Precision)
}

// resolveMonitorState reports condition_state for edge monitors only. Level
// monitors never write it, so it would read false while they fire.
func resolveMonitorState(monitor *model.BalanceMonitor, conditionState bool) {
	if monitor.TriggerMode() == model.TriggerEdge {
		monitor.ConditionState = &conditionState
	}
}

// UpdateMonitor updates an existing balance monitor in the database.
//
// call_back_url is deliberately not written: BalanceMonitor.CallBackURL is
// tagged json:"-", so a request can never populate it, and writing it here only
// ever cleared the URL the monitor was created with.
//
// Parameters:
// - monitor: A pointer to the `BalanceMonitor` object containing the updated values.
//
// Returns:
// - error: If the update fails, an appropriate `APIError` is returned.
func (d Datasource) UpdateMonitor(monitor *model.BalanceMonitor) error {
	if monitor.Trigger != "" {
		trigger, err := model.NormalizeTrigger(monitor.Trigger)
		if err != nil {
			return apierror.NewAPIError(apierror.ErrBadRequest, err.Error(), err)
		}
		monitor.Trigger = trigger
	}

	if monitor.Condition.PreciseValue == nil {
		monitor.Condition.PreciseValue = model.MonitorPreciseValue(monitor.Condition.Value, monitor.Condition.Precision)
	}

	// An omitted trigger keeps the stored mode. Edge state is re-armed only when
	// what the monitor watches changes: re-arming on a description edit would
	// re-send an alert for a crossing that was already reported.
	result, err := d.Conn.ExecContext(context.Background(), `
		UPDATE blnk.balance_monitors AS m
		SET balance_id = $2, field = $3, operator = $4, value = $5, description = $6, precision = $7, precise_value = $8,
		    trigger_type = n.trigger_type,
		    condition_state = CASE WHEN n.rearm THEN FALSE ELSE m.condition_state END,
		    state_version = CASE WHEN n.rearm THEN 0 ELSE m.state_version END,
		    state_changed_at = CASE WHEN n.rearm THEN NULL ELSE m.state_changed_at END
		FROM (
			SELECT monitor_id,
			       COALESCE(NULLIF($9, ''), trigger_type) AS trigger_type,
			       (balance_id, field, operator, precise_value, trigger_type)
			           IS DISTINCT FROM ($2, $3, $4, $8::BIGINT, COALESCE(NULLIF($9, ''), trigger_type)) AS rearm
			FROM blnk.balance_monitors WHERE monitor_id = $1
		) AS n
		WHERE m.monitor_id = n.monitor_id
	`, monitor.MonitorID, monitor.BalanceID, monitor.Condition.Field, monitor.Condition.Operator, monitor.Condition.Value, monitor.Description, monitor.Condition.Precision, monitor.Condition.PreciseValue.String(), monitor.Trigger)
	// If an error occurred during execution, return an internal server error
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to update monitor", err)
	}

	// Check how many rows were affected by the update
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		// If an error occurred while checking rows affected, return an internal server error
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get rows affected", err)
	}

	// If no rows were affected, return a not found error indicating the monitor does not exist
	if rowsAffected == 0 {
		return apierror.NewAPIError(apierror.ErrBalMonitorNotFound, fmt.Sprintf("Monitor with ID '%s' not found", monitor.MonitorID), nil)
	}

	// Return nil if the update was successful
	return nil
}

// DeleteMonitor deletes a balance monitor from the database by its monitor ID.
// It removes the monitor from the `blnk.balance_monitors` table.
//
// Parameters:
// - id: The ID of the monitor to be deleted.
//
// Returns:
// - error: If the deletion fails or the monitor is not found, an appropriate `APIError` is returned.
func (d Datasource) DeleteMonitor(id string) error {
	// Execute the SQL DELETE statement, removing the monitor by its ID
	result, err := d.Conn.ExecContext(context.Background(), `
		DELETE FROM blnk.balance_monitors WHERE monitor_id = $1
	`, id)
	// If an error occurred during execution, return an internal server error
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to delete monitor", err)
	}

	// Check how many rows were affected by the delete operation
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		// If an error occurred while checking rows affected, return an internal server error
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get rows affected", err)
	}

	// If no rows were affected, return a not found error indicating the monitor does not exist
	if rowsAffected == 0 {
		return apierror.NewAPIError(apierror.ErrBalMonitorNotFound, fmt.Sprintf("Monitor with ID '%s' not found", id), nil)
	}

	// Return nil if the deletion was successful
	return nil
}

// TransitionMonitorState records the truth value an evaluation observed and
// reports whether that evaluation is the one that moved the monitor, which is
// what entitles an edge-triggered caller to send.
//
// Monitor checks run in detached goroutines after the balance lock is released,
// so evaluations of the same monitor race and arrive out of order. Both guards
// are load-bearing:
//
//   - condition_state IS DISTINCT FROM $2 makes the read and the write one
//     statement, so concurrent evaluations serialise on the row and only one of
//     them can observe the transition.
//   - state_version < $3 discards an evaluation a later balance version has
//     overtaken, which would otherwise alert on a balance that has since
//     recovered and then swallow the next real crossing.
//   - balance_id = $4 discards an evaluation for a balance this monitor no
//     longer watches. Versions count per balance, so without it a stale
//     evaluation left in another balance's monitor cache could pin
//     state_version above anything the monitor's own balance will reach for
//     thousands of transactions, silencing it.
//
// balanceVersion is model.Balance.Version: bumped only after a successful
// persist, under the optimistic lock, so it is strictly increasing per balance.
func (d Datasource) TransitionMonitorState(ctx context.Context, monitorID, balanceID string, conditionMet bool, balanceVersion int64) (bool, error) {
	result, err := d.Conn.ExecContext(ctx, `
		UPDATE blnk.balance_monitors
		SET condition_state = $2, state_version = $3, state_changed_at = NOW()
		WHERE monitor_id = $1
		  AND balance_id = $4
		  AND condition_state IS DISTINCT FROM $2
		  AND state_version < $3
	`, monitorID, conditionMet, balanceVersion, balanceID)
	if err != nil {
		return false, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to transition monitor state", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get rows affected", err)
	}

	return rowsAffected == 1, nil
}

// ReleaseMonitorState puts a monitor back to armed after a transition this
// process owned could not be delivered, so the next transaction gets another
// chance at the same crossing.
//
// The version guard is equality, not "less than": this undoes our own write and
// nobody else's, and correctly does nothing once a newer evaluation has moved
// the monitor on.
func (d Datasource) ReleaseMonitorState(ctx context.Context, monitorID, balanceID string, balanceVersion int64) error {
	_, err := d.Conn.ExecContext(ctx, `
		UPDATE blnk.balance_monitors
		SET condition_state = FALSE, state_changed_at = NOW()
		WHERE monitor_id = $1
		  AND balance_id = $3
		  AND state_version = $2
		  AND condition_state = TRUE
	`, monitorID, balanceVersion, balanceID)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to release monitor state", err)
	}

	return nil
}

// TakeBalanceSnapshots creates daily snapshots of balances in batches.
// It uses the PostgreSQL function to process balances in chunks to avoid memory issues
// with large datasets.
//
// Parameters:
// - ctx: Context for the operation, allowing for timeouts and cancellation
// - batchSize: The number of balances to process in each batch
//
// Returns:
// - int: The total number of snapshots created
// - error: Returns an APIError if the operation fails
func (d Datasource) TakeBalanceSnapshots(ctx context.Context, batchSize int) (int, error) {
	var totalProcessed int

	// Call the PostgreSQL function to take snapshots in batches
	err := d.Conn.QueryRowContext(ctx, `
        SELECT blnk.take_daily_balance_snapshots_batched($1)
    `, batchSize).Scan(&totalProcessed)
	if err != nil {
		return 0, apierror.NewAPIError(
			apierror.ErrInternalServer,
			"Failed to take balance snapshots",
			err,
		)
	}

	return totalProcessed, nil
}

// validateBalanceTimeParams validates the input parameters for GetBalanceAtTime
func validateBalanceTimeParams(balanceID string, targetTime time.Time) error {
	if balanceID == "" {
		return apierror.NewAPIError(apierror.ErrBadRequest, "Balance ID cannot be empty", nil)
	}

	if targetTime.IsZero() {
		return apierror.NewAPIError(apierror.ErrBadRequest, "Target time cannot be zero", nil)
	}

	return nil
}

// getBalanceInfo retrieves basic information about a balance
func (d Datasource) getBalanceInfo(ctx context.Context, tx *sql.Tx, balanceID string) (currency string, createdAt time.Time, err error) {
	err = tx.QueryRowContext(ctx, `
		SELECT currency, created_at FROM blnk.balances WHERE balance_id = $1
	`, balanceID).Scan(&currency, &createdAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return "", time.Time{}, apierror.NewAPIError(
				apierror.ErrBalNotFound,
				fmt.Sprintf("Balance '%s' not found", balanceID),
				err,
			)
		}
		return "", time.Time{}, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get balance information", err)
	}

	return currency, createdAt, nil
}

// getMostRecentSnapshot finds the most recent balance snapshot before the target time.
// lastTxSeq is the highest APPLIED transactions.id the snapshot contains.
// Snapshots taken before last_tx_seq existed are skipped: nothing tells which
// transactions they hold, so the balance is rebuilt from genesis instead.
func (d Datasource) getMostRecentSnapshot(ctx context.Context, tx *sql.Tx, balanceID string, targetTime time.Time) (creditBalance, debitBalance *big.Int, snapshotTime time.Time, lastTxSeq int64, err error) {
	snapshot := tx.QueryRowContext(ctx, `
		SELECT 
			balance,
			credit_balance,
			debit_balance,
			snapshot_time,
			last_tx_seq
		FROM blnk.balance_snapshots
		WHERE balance_id = $1
		AND snapshot_time <= $2
		AND last_tx_seq IS NOT NULL
		ORDER BY snapshot_time DESC
		LIMIT 1
	`, balanceID, targetTime)

	var snapshotBalance, snapshotCredit, snapshotDebit string

	err = snapshot.Scan(&snapshotBalance, &snapshotCredit, &snapshotDebit, &snapshotTime, &lastTxSeq)

	switch err {
	case nil:
		// Snapshot found, use it as starting point
		creditBalance, err = parseBigInt(snapshotCredit)
		if err != nil {
			return nil, nil, time.Time{}, 0, fmt.Errorf("failed to parse snapshot credit_balance: %w", err)
		}
		debitBalance, err = parseBigInt(snapshotDebit)
		if err != nil {
			return nil, nil, time.Time{}, 0, fmt.Errorf("failed to parse snapshot debit_balance: %w", err)
		}
		logrus.WithFields(logrus.Fields{
			"balance_id": balanceID,
			"time":       snapshotTime,
			"credit":     snapshotCredit,
			"debit":      snapshotDebit,
		}).Debug("found snapshot for balance")
		// snapshot_time is the one TIMESTAMPTZ in the ledger's time arithmetic,
		// so the driver hands it back in the session's zone. The caller passes
		// it straight to fetchTransactions as the lower bound of a range over
		// blnk.transactions.created_at / effective_date, which are plain
		// TIMESTAMP holding UTC wall clocks -- every writer normalises with
		// txn.CreatedAt.UTC() before the insert. A plain TIMESTAMP comparison
		// discards the offset rather than applying it, so an unconverted bound
		// arrives shifted by the session's UTC offset and the range silently
		// moves: east of UTC it narrows and post-snapshot transactions are
		// dropped, west of UTC it widens and pre-snapshot transactions are
		// applied on top of the snapshot that already accounts for them. No
		// error either way -- just a wrong historical balance. Converting here
		// puts the bound on the same clock as the columns it bounds.
		return creditBalance, debitBalance, snapshotTime.UTC(), lastTxSeq, nil
	case sql.ErrNoRows:
		// No snapshot found, calculate from genesis (all transactions)
		logrus.WithField("balance_id", balanceID).Debug("no snapshot found, calculating from genesis")
		return new(big.Int).SetInt64(0), new(big.Int).SetInt64(0), time.Time{}, genesisTxSeq, nil
	}

	// Other error occurred
	return nil, nil, time.Time{}, 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get balance snapshot", err)
}

// genesisTxSeq is the replay start that contains no transactions.
const genesisTxSeq int64 = 0

// replayTransaction is a transaction that moves a balance between a snapshot
// and the target time. InSnapshot rows are already counted in the snapshot but
// take effect after the target time, so they are reversed rather than applied.
type replayTransaction struct {
	PreciseAmount string
	Source        string
	Destination   string
	CreatedAt     time.Time
	EffectiveDate time.Time
	InSnapshot    bool
}

// fetchTransactions retrieves the transactions that separate a snapshot from the
// balance at targetTime: ones missing from the snapshot and effective by
// targetTime, and ones in the snapshot but effective after it. A snapshot holds
// whatever was applied when it was taken, so membership is id <= lastTxSeq.
func fetchTransactions(ctx context.Context, tx *sql.Tx, balanceID string, lastTxSeq int64, targetTime time.Time) (*sql.Rows, error) {
	logrus.WithFields(logrus.Fields{
		"balance_id":  balanceID,
		"last_tx_seq": lastTxSeq,
		"end_time":    targetTime,
	}).Debug("querying transactions")

	rows, err := tx.QueryContext(ctx, `
        SELECT precise_amount, source, destination, created_at, 
               COALESCE(effective_date, created_at) as effective_date,
               id <= $2 as in_snapshot
        FROM blnk.transactions
        WHERE (source = $1 OR destination = $1)
        AND status = 'APPLIED'
        AND (
            (id > $2 AND COALESCE(effective_date, created_at) <= $3)
            OR (id <= $2 AND COALESCE(effective_date, created_at) > $3)
        )
        ORDER BY COALESCE(effective_date, created_at) ASC
    `, balanceID, lastTxSeq, targetTime)
	if err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get transactions", err)
	}

	return rows, nil
}

// applyTransaction applies a single transaction to update balance totals,
// or reverses it when it is already counted in the snapshot.
func applyTransaction(txn replayTransaction, balanceID string, creditBalance, debitBalance *big.Int,
) (*big.Int, *big.Int, error) {
	txAmount, ok := new(big.Int).SetString(txn.PreciseAmount, 10)
	if !ok {
		return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Invalid transaction amount", nil)
	}
	if txn.InSnapshot {
		txAmount.Neg(txAmount)
	}

	// Use the transaction amount to update the appropriate balance
	if txn.Source == balanceID {
		debitBalance = new(big.Int).Add(debitBalance, txAmount)
	}
	if txn.Destination == balanceID {
		creditBalance = new(big.Int).Add(creditBalance, txAmount)
	}

	return creditBalance, debitBalance, nil
}

// calculateBalanceFromTransactions applies transactions to calculate the balance at a specific time
func (d Datasource) calculateBalanceFromTransactions(ctx context.Context, tx *sql.Tx, balanceID string, lastTxSeq int64, targetTime time.Time, initialCredit, initialDebit *big.Int) (creditBalance, debitBalance *big.Int, err error) {
	creditBalance = new(big.Int).Set(initialCredit)
	debitBalance = new(big.Int).Set(initialDebit)

	// Fetch relevant transactions
	rows, err := fetchTransactions(ctx, tx, balanceID, lastTxSeq, targetTime)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()

	// Count of processed transactions for debugging
	transactionCount := 0

	// Apply transactions
	for rows.Next() {
		var txn replayTransaction

		if err := rows.Scan(&txn.PreciseAmount, &txn.Source, &txn.Destination, &txn.CreatedAt, &txn.EffectiveDate, &txn.InSnapshot); err != nil {
			return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan transaction", err)
		}

		// Apply this transaction to update balances
		creditBalance, debitBalance, err = applyTransaction(txn, balanceID, creditBalance, debitBalance)
		if err != nil {
			return nil, nil, err
		}

		transactionCount++
	}

	logrus.WithFields(logrus.Fields{
		"balance_id":        balanceID,
		"transaction_count": transactionCount,
	}).Debug("processed transactions")

	if err = rows.Err(); err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error processing transactions", err)
	}

	return creditBalance, debitBalance, nil
}

// GetBalanceAtTime retrieves the balance state at a specific point in time.
// It finds the most recent snapshot before the target time and applies any subsequent
// transactions to calculate the exact balance state. If fromSource is true, it skips
// using snapshots and calculates directly from all transactions.
//
// Parameters:
// - ctx: Context for the database operations
// - balanceID: The ID of the balance to query
// - targetTime: The point in time for which to get the balance state
// - fromSource: If true, calculation is done from all transactions rather than using snapshots
//
// Returns:
// - *Balance: The calculated balance state at the target time
// - error: An APIError if any issues occur during the operation
func (d Datasource) GetBalanceAtTime(ctx context.Context, balanceID string, targetTime time.Time, fromSource bool) (*model.Balance, error) {
	// Add context timeout
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Validate inputs
	if err := validateBalanceTimeParams(balanceID, targetTime); err != nil {
		return nil, err
	}

	// targetTime is the upper bound of a range over blnk.transactions.created_at
	// / effective_date, which are plain TIMESTAMP holding UTC wall clocks
	// because every writer normalises to UTC before the insert.
	//
	// A TIMESTAMP comparison discards the offset on whatever it is given, so a
	// caller's zone would otherwise be dropped rather than applied:
	// ?timestamp=2024-01-01T15:00:00+05:30 would cut off at 15:00 UTC, five and
	// a half hours after the instant that was actually asked for, and quietly
	// include transactions from the gap. Converting first keeps the instant and
	// makes the answer identical for every way of writing the same moment.
	// Unlike the snapshot bound this one is wrong on a UTC session too — it
	// depends on the caller's offset, not the server's.
	targetTime = targetTime.UTC()

	// Start transaction
	tx, err := d.Conn.BeginTx(ctx, &sql.TxOptions{
		ReadOnly:  true,
		Isolation: sql.LevelRepeatableRead,
	})
	if err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to start transaction", err)
	}
	defer func() {
		if err != nil {
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				logrus.WithError(rollbackErr).WithField("original_error", err.Error()).Error("GetBalanceAtTime: failed to rollback transaction")
			}
		}
	}()

	// Get basic balance information
	currency, balanceCreatedAt, err := d.getBalanceInfo(ctx, tx, balanceID)
	if err != nil {
		return nil, err
	}

	var creditBalance, debitBalance *big.Int
	var lastTxSeq int64

	if fromSource {
		// Skip snapshots and start from zero
		logrus.WithField("balance_id", balanceID).Debug("skipping snapshots, calculating from genesis")
		creditBalance = new(big.Int).SetInt64(0)
		debitBalance = new(big.Int).SetInt64(0)
		lastTxSeq = genesisTxSeq
	} else {
		// Try to find the most recent snapshot
		creditBalance, debitBalance, _, lastTxSeq, err = d.getMostRecentSnapshot(ctx, tx, balanceID, targetTime)
		if err != nil {
			return nil, err
		}
	}

	// Calculate the balance by applying transactions since the snapshot (or from genesis)
	creditBalance, debitBalance, err = d.calculateBalanceFromTransactions(
		ctx, tx, balanceID, lastTxSeq, targetTime, creditBalance, debitBalance)
	if err != nil {
		return nil, err
	}

	// Calculate final balance
	balance := new(big.Int).Sub(creditBalance, debitBalance)

	logrus.WithFields(logrus.Fields{
		"balance_id":  balanceID,
		"target_time": targetTime,
		"credit":      creditBalance.String(),
		"debit":       debitBalance.String(),
		"balance":     balance.String(),
	}).Debug("final calculated balance")

	// Commit transaction
	if err := tx.Commit(); err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to commit transaction", err)
	}

	// Construct result
	result := &model.Balance{
		BalanceID:     balanceID,
		Balance:       balance,
		CreditBalance: creditBalance,
		DebitBalance:  debitBalance,
		Currency:      currency,
		CreatedAt:     balanceCreatedAt,
	}

	return result, nil
}

// UpdateBalanceIdentity updates the identity_id of a balance entry in the database.
//
// Parameters:
// - balanceID: The unique identifier of the balance whose identity reference is to be updated.
// - identityID: The identity ID to be associated with the balance.
//
// Returns:
// - error: An error is returned if the balance or identity does not exist or the database operation fails.
func (d Datasource) UpdateBalanceIdentity(balanceID string, identityID string) error {
	// Execute the SQL update statement to change the identity_id for the specified balance.
	result, err := d.Conn.ExecContext(context.Background(), `
		UPDATE blnk.balances
		SET identity_id = $2
		WHERE balance_id = $1
	`, balanceID, identityID)
	// Handle SQL execution errors
	if err != nil {
		// Delegate to apierror for consistent error handling across the project
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to update balance identity", err)
	}

	// Ensure a row was actually updated
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get rows affected", err)
	}

	if rowsAffected == 0 {
		// No rows were updated – the balance record does not exist
		return apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", balanceID), nil)
	}

	return nil
}

// GetAllBalancesWithFilter retrieves balances with advanced filtering support.
// It delegates to GetAllBalancesWithFilterAndOptions with nil options.
//
// Parameters:
// - ctx: Context for the database operation.
// - filters: A QueryFilterSet containing the filter conditions.
// - limit: The maximum number of balances to return.
// - offset: The offset to start fetching balances from (for pagination).
//
// Returns:
// - []model.Balance: A slice of balances matching the filter criteria.
// - error: An error if the query fails or if there's an issue processing the results.
func (d Datasource) GetAllBalancesWithFilter(ctx context.Context, filters *filter.QueryFilterSet, limit, offset int) ([]model.Balance, error) {
	balances, _, err := d.GetAllBalancesWithFilterAndOptions(ctx, filters, nil, limit, offset)
	return balances, err
}

// GetAllBalancesWithFilterAndOptions retrieves balances with filtering, sorting, and optional count.
// It uses the filter package to build SQL WHERE and ORDER BY conditions.
//
// Parameters:
// - ctx: Context for the database operation.
// - filters: A QueryFilterSet containing the filter conditions.
// - opts: Query options including sorting and count settings.
// - limit: The maximum number of balances to return.
// - offset: The offset to start fetching balances from (for pagination).
//
// Returns:
// - []model.Balance: A slice of balances matching the filter criteria.
// - *int64: Optional total count of matching records (if opts.IncludeCount is true).
// - error: An error if the query fails or if there's an issue processing the results.
func (d Datasource) GetAllBalancesWithFilterAndOptions(ctx context.Context, filters *filter.QueryFilterSet, opts *filter.QueryOptions, limit, offset int) ([]model.Balance, *int64, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}

	if opts == nil {
		opts = &filter.QueryOptions{}
	}
	if err := filter.ValidateSortByForTable(opts, "balances"); err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrBadRequest, "Invalid sort_by field", nil)
	}

	result, err := filter.BuildWithOptions(filters, "balances", "", 1, opts)
	if err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrBadRequest, fmt.Sprintf("Invalid filter: %s", err.Error()), err)
	}

	// Determine select fields based on whether count is requested
	selectFields := "balance_id, indicator, balance, credit_balance, debit_balance, inflight_balance, inflight_credit_balance, inflight_debit_balance, currency, ledger_id, COALESCE(identity_id, '') as identity_id, created_at, meta_data"
	if opts != nil && opts.IncludeCount {
		selectFields += ", COUNT(*) OVER() AS total_count"
	}

	// Build base query
	baseQuery := fmt.Sprintf(`
		SELECT %s
		FROM blnk.balances
	`, selectFields)

	var args []interface{}
	args = append(args, result.Args...)
	argPos := result.NextArgPos

	// Add WHERE clause if filters are provided
	if len(result.Conditions) > 0 {
		logicalOperator := filter.LogicalAnd
		if filters != nil {
			logicalOperator = filters.LogicalOperator
		}
		baseQuery += " WHERE " + filter.BuildConditionExpression(result.Conditions, logicalOperator)
	}

	// Add ORDER BY clause
	baseQuery += " ORDER BY " + result.OrderBy

	// Add pagination
	baseQuery += fmt.Sprintf(" LIMIT $%d OFFSET $%d", argPos, argPos+1)
	args = append(args, limit, offset)

	var indicator sql.NullString
	rows, err := d.Conn.QueryContext(ctx, baseQuery, args...)
	if err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve balances", err)
	}
	defer func() { _ = rows.Close() }()

	var balances []model.Balance
	var totalCount *int64
	var balanceValue, creditBalanceValue, debitBalanceValue string
	var inflightBalanceValue, inflightCreditBalanceValue, inflightDebitBalanceValue string

	for rows.Next() {
		balance := model.Balance{}
		var metaDataJSON []byte

		if opts != nil && opts.IncludeCount {
			var count int64
			err = rows.Scan(
				&balance.BalanceID,
				&indicator,
				&balanceValue,
				&creditBalanceValue,
				&debitBalanceValue,
				&inflightBalanceValue,
				&inflightCreditBalanceValue,
				&inflightDebitBalanceValue,
				&balance.Currency,
				&balance.LedgerID,
				&balance.IdentityID,
				&balance.CreatedAt,
				&metaDataJSON,
				&count,
			)
			if totalCount == nil {
				totalCount = &count
			}
		} else {
			err = rows.Scan(
				&balance.BalanceID,
				&indicator,
				&balanceValue,
				&creditBalanceValue,
				&debitBalanceValue,
				&inflightBalanceValue,
				&inflightCreditBalanceValue,
				&inflightDebitBalanceValue,
				&balance.Currency,
				&balance.LedgerID,
				&balance.IdentityID,
				&balance.CreatedAt,
				&metaDataJSON,
			)
		}
		if err != nil {
			return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan balance data", err)
		}

		if indicator.Valid {
			balance.Indicator = indicator.String
		} else {
			balance.Indicator = ""
		}

		balance.Balance, err = parseBigInt(balanceValue)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse balance: %w", err)
		}
		balance.CreditBalance, err = parseBigInt(creditBalanceValue)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse credit_balance: %w", err)
		}
		balance.DebitBalance, err = parseBigInt(debitBalanceValue)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse debit_balance: %w", err)
		}
		balance.InflightBalance, err = parseBigInt(inflightBalanceValue)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse inflight_balance: %w", err)
		}
		balance.InflightCreditBalance, err = parseBigInt(inflightCreditBalanceValue)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse inflight_credit_balance: %w", err)
		}
		balance.InflightDebitBalance, err = parseBigInt(inflightDebitBalanceValue)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse inflight_debit_balance: %w", err)
		}

		err = json.Unmarshal(metaDataJSON, &balance.MetaData)
		if err != nil {
			return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to unmarshal metadata", err)
		}

		balances = append(balances, balance)
	}

	if err = rows.Err(); err != nil {
		return nil, nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error occurred while iterating over balances", err)
	}

	return balances, totalCount, nil
}
