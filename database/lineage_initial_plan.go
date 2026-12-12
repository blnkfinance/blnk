package database

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/blnkfinance/blnk/model"
)

// SaveInitialLineagePlan freezes the first plan before any initial shadow
// movements are written. PostgreSQL serializes competing updates of the row,
// so every caller receives the winning payload even after a Redis lease expires.
// A previously published hold manifest takes precedence over a new plan.
func (d Datasource) SaveInitialLineagePlan(ctx context.Context, transactionID string, plan []byte) ([]byte, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(plan, &object); err != nil || object == nil {
		return nil, fmt.Errorf("initial lineage plan must be a JSON object")
	}
	var payload []byte
	err := d.Conn.QueryRowContext(ctx, `
		UPDATE blnk.lineage_outbox
		SET payload = CASE
			WHEN payload->'shadow_holds' IS NOT NULL AND payload->'shadow_holds' <> 'null'::jsonb THEN payload
			WHEN payload->'initial_plan' IS NOT NULL AND payload->'initial_plan' <> 'null'::jsonb THEN payload
			ELSE jsonb_set(payload, '{initial_plan}', $1::jsonb, true)
		END
		WHERE transaction_id = $2
		  AND inflight = true
		  AND lineage_type IN ('credit', 'debit', 'both')
		  AND jsonb_typeof(payload) = 'object'
		RETURNING payload
	`, plan, transactionID).Scan(&payload)
	if err != nil {
		return nil, fmt.Errorf("failed to freeze initial lineage plan for %s: %w", transactionID, err)
	}
	return payload, nil
}

// EnsureInitialLineageMapping repairs a frozen plan's mapping after its shadow
// movement lands. An identity change may already have installed newer endpoints;
// a stale worker must never replace them and hide the newer provider's funds.
func (d Datasource) EnsureInitialLineageMapping(ctx context.Context, mapping model.LineageMapping) error {
	var id int64
	err := d.Conn.QueryRowContext(ctx, `
		INSERT INTO blnk.lineage_mappings AS current_mapping
			(balance_id, provider, shadow_balance_id, aggregate_balance_id, identity_id, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (balance_id, provider) DO UPDATE
		SET shadow_balance_id = EXCLUDED.shadow_balance_id
		WHERE current_mapping.shadow_balance_id = EXCLUDED.shadow_balance_id
		  AND current_mapping.aggregate_balance_id = EXCLUDED.aggregate_balance_id
		RETURNING id
	`, mapping.BalanceID, mapping.Provider, mapping.ShadowBalanceID, mapping.AggregateBalanceID,
		mapping.IdentityID, time.Now()).Scan(&id)
	if err != nil {
		return fmt.Errorf("failed to preserve initial lineage mapping for %s/%s: %w", mapping.BalanceID, mapping.Provider, err)
	}
	return nil
}
