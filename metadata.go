package blnk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/notification"
	"github.com/blnkfinance/blnk/model"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

// ErrEntityNotFound is returned by UpdateMetadata when the target entity
// does not exist. API handlers match it with errors.Is to return 404.
var ErrEntityNotFound = errors.New("entity not found")

// serverOwnedTransactionFlagKeys are execution controls stored in transaction
// meta_data. The transactions table has no columns for them, so coalescing and
// stuck-queue recovery copy these keys back onto the struct. A client metadata
// patch must not change them. UpdateTransactionMetadata strips the same keys.
var serverOwnedTransactionFlagKeys = []string{"allow_overdraft", "overdraft_limit", "inflight", "atomic"}

// A client must not exhaust a payment's retry budget before its first attempt.
var queueRecoveryMetadataKeys = []string{"recovery_attempts", "recovery_status", "recovery_last_attempt"}

// engineOwnedTransactionMetadataKeys are written and read by the engine
// itself: batch linkage, lineage shadows, queue routing, recovery and
// rejection bookkeeping, the reconciliation trigger in SQL, and the fund
// lineage keys (the provider that decides whether shadow settlement runs, the
// allocation it settles, and the shadow-only linkage keys). An inflight commit
// or void patch must not set, change or clear them on the child it records.
var engineOwnedTransactionMetadataKeys = []string{
	"QUEUED_PARENT_TRANSACTION",
	"BLNK_RUN_RECONCILIATION",
	"_shadow_for",
	"_provider",
	"_lineage_type",
	"_main_balance",
	"_identity_id",
	"_from_balance",
	"_allocation",
	LineageProviderKey,
	LineageFundAllocation,
	"queue_lane",
	"blnk_rejection_reason",
	"recovery_attempts",
	"recovery_status",
	"recovery_last_attempt",
}

// metadataUpdatedWebhookData flattens a resource snapshot into the webhook
// `data` object, matching ledger.created / balance.created / identity.created:
// resource fields sit at the top of `data`, with event_id and timestamp added
// as sibling keys for idempotency.
//
// Contract:
//   - Represents the committed update that triggered the event (not a later
//     re-read of mutable entity state).
//   - event_id uniquely identifies this notification for consumer idempotency.
//   - timestamp is when the event was enqueued (UTC).
//   - Ledgers, balances, and identities include the resource fields plus
//     merged meta_data for this write.
//   - Transactions include transaction_id and meta_data_patch (the JSON
//     object this request applied). The DB JSONB-merges that patch onto the
//     matching row(s); this event does not re-read the merged result.
//
// Delivery is at-least-once via the webhook queue. Ordering per entity is not
// guaranteed when concurrent updates race. Consumers should dedupe on event_id.
func metadataUpdatedWebhookData(entitySnapshot interface{}) (map[string]interface{}, error) {
	raw, err := json.Marshal(entitySnapshot)
	if err != nil {
		return nil, err
	}
	// UseNumber keeps balance amounts above 2^53 exact.
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var data map[string]interface{}
	if err := decoder.Decode(&data); err != nil {
		return nil, err
	}
	if data == nil {
		data = map[string]interface{}{}
	}
	data["event_id"] = uuid.NewString()
	data["timestamp"] = time.Now().UTC()
	return data, nil
}

// getEntityTypeFromID determines the entity type from the ID prefix.
// It analyzes the prefix of the provided ID and returns the corresponding entity type.
//
// Parameters:
// - id: A string representing the entity ID to analyze.
//
// Returns:
// - string: The determined entity type ("transactions", "ledgers", "balances", or "identities").
// - error: An error if the ID format is invalid.
func getEntityTypeFromID(id string) (string, error) {
	switch {
	case strings.HasPrefix(id, "txn_"):
		return "transactions", nil
	case strings.HasPrefix(id, "bulk_"):
		return "transactions", nil
	case strings.HasPrefix(id, "ldg_"):
		return "ledgers", nil
	case strings.HasPrefix(id, "bln_"):
		return "balances", nil
	case strings.HasPrefix(id, "idt_"):
		return "identities", nil
	default:
		return "", fmt.Errorf("invalid entity ID format: %s", id)
	}
}

// metadataUpdatedEventName returns the webhook event name for a metadata update
// on the given entity type collection name (e.g. "ledgers" → "ledger.metadata.updated").
func metadataUpdatedEventName(entityType string) string {
	switch entityType {
	case "ledgers":
		return "ledger.metadata.updated"
	case "balances":
		return "balance.metadata.updated"
	case "identities":
		return "identity.metadata.updated"
	case "transactions":
		return "transaction.metadata.updated"
	default:
		return entityType + ".metadata.updated"
	}
}

// cloneMetadata returns a copy of src so adding or replacing a top-level key on
// either map afterwards does not affect webhook/index snapshots. The copy is
// shallow: nested values are shared, which is safe here because the patch comes
// straight off the request body and is not mutated after the merge.
func cloneMetadata(src map[string]interface{}) map[string]interface{} {
	if src == nil {
		return map[string]interface{}{}
	}
	out := make(map[string]interface{}, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

// enqueueMetadataUpdatedWebhook enqueues a *.metadata.updated webhook after the
// metadata merge has already been committed. SendWebhook writes the task to
// Redis before returning, so a successful call means the event is durably
// queued rather than held in process memory.
//
// The enqueue is deliberately best-effort and never surfaces to the caller.
// By the time this runs the merge is committed and authoritative, so failing
// the HTTP request would report a successful write as failed: clients would
// retry a write that already applied, and each retry would emit another event
// with a fresh event_id for the same logical update — duplicates consumers
// cannot collapse. Reporting the committed write honestly is what keeps
// event_id meaningful as a dedupe key.
//
// The resulting guarantee is therefore:
//   - the merge is authoritative and reported as 200 once committed;
//   - event delivery is at-least-once only after a successful Redis enqueue;
//     if enqueue fails after commit the notification is permanently dropped
//     (logged and sent to notification.NotifyError). Consumers must treat
//     the API as the source of truth and may poll when webhook delivery is
//     required. A transactional outbox is the upgrade path if lossless
//     notification becomes a requirement;
//   - asynq redelivers this exact payload on worker retry, so retried
//     deliveries carry the same event_id;
//
// No-ops when asynq is unset or no webhook URL is configured. Called from
// UpdateMetadata and from UpdateIdentity after a public meta_data replace.
// Internal writers, including field tokenization, stay silent.
func (l *Blnk) enqueueMetadataUpdatedWebhook(entityType string, entitySnapshot interface{}) {
	if l.asynqClient == nil {
		return
	}

	payload, err := metadataUpdatedWebhookData(entitySnapshot)
	if err != nil {
		logrus.WithError(err).WithField("entity_type", entityType).Error("failed to build metadata.updated webhook payload; metadata merge is committed, event dropped")
		notification.NotifyError(err)
		return
	}
	if err := l.SendWebhook(NewWebhook{
		Event:   metadataUpdatedEventName(entityType),
		Payload: payload,
	}); err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"event":       metadataUpdatedEventName(entityType),
			"event_id":    payload["event_id"],
			"entity_type": entityType,
		}).Error("failed to enqueue metadata.updated webhook; metadata merge is committed, event dropped")
		notification.NotifyError(err)
	}
}

// queueMetadataIndexRefresh enqueues a worker-side refresh for one entity.
// The index worker re-reads Postgres before upserting so queue ordering cannot
// publish an older metadata snapshot after a newer commit.
func (l *Blnk) queueMetadataIndexRefresh(collection, entityID string) {
	if l.queue == nil {
		return
	}
	go func() {
		if err := l.queue.queueIndexRefresh(entityID, collection); err != nil {
			notification.NotifyError(err)
		}
	}()
}

// queueTransactionMetadataIndexRefresh enqueues a worker-side refresh for every
// transaction row touched by a metadata scope (txn_ or bulk_ ID).
func (l *Blnk) queueTransactionMetadataIndexRefresh(scopeID string) {
	if l.queue == nil {
		return
	}
	go func() {
		if err := l.queue.queueIndexRefreshScope(scopeID, "transactions"); err != nil {
			notification.NotifyError(err)
		}
	}()
}

// prepareTransactionForSearchIndex hydrates top-level Typesense fields from
// meta_data before upsert. DB reads leave allow_overdraft and inflight on the
// struct at false even when meta_data carries the flags; upserting that stub
// would overwrite indexed inflight documents with allow_overdraft=false and
// inflight=false. inflight_expiry_date is not persisted in Postgres today, so
// metadata reindex cannot restore it from a row read (same limitation as full
// reindex from GetAllTransactions).
func prepareTransactionForSearchIndex(txn *model.Transaction) {
	restoreTransactionFlagsFromMetadata(txn)
}

// ledgerMetadataSnapshot copies ledger with the committed metadata for this update.
func ledgerMetadataSnapshot(ledger *model.Ledger, committedMeta map[string]interface{}) model.Ledger {
	snap := *ledger
	snap.MetaData = cloneMetadata(committedMeta)
	return snap
}

// balanceMetadataSnapshot copies balance with the committed metadata for this
// update.
//
// The monetary fields on the copy are the ones this request read before the
// merge, deliberately: the event describes a committed metadata write, not the
// balance's current position. Consumers must not treat balance,
// credit_balance, debit_balance or the inflight/queued fields on a
// balance.metadata.updated event as authoritative — a transaction may have
// applied since. Read the balance back if the position matters.
func balanceMetadataSnapshot(balance *model.Balance, committedMeta map[string]interface{}) *model.Balance {
	snap := balance.Clone()
	snap.MetaData = cloneMetadata(committedMeta)
	return snap
}

// identityMetadataSnapshot copies identity with the committed metadata for this update.
func identityMetadataSnapshot(identity *model.Identity, committedMeta map[string]interface{}) model.Identity {
	snap := *identity
	snap.MetaData = cloneMetadata(committedMeta)
	return snap
}

// transactionMetadataSnapshot is the immutable body for transaction metadata
// updates. meta_data_patch is the object this request applied (the DB merges
// it onto matching rows); it is not a re-read of the merged meta_data column.
func transactionMetadataSnapshot(entityID string, patch map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{
		"transaction_id":  entityID,
		"meta_data_patch": cloneMetadata(patch),
	}
}

// UpdateMetadata updates the metadata for a given entity ID.
//
// Ordering per branch is: load current state, persist the merge, then emit
// side effects. Once the merge is persisted the call succeeds; the returned
// error only ever describes a failure to look up or persist, never a failure
// to publish. Both side effects are best-effort:
//   - the *.metadata.updated webhook is enqueued to Redis (see
//     enqueueMetadataUpdatedWebhook for the delivery guarantee), and
//   - the Typesense reindex is queued asynchronously.
//
// Parameters:
// - ctx: The context for the operation.
// - entityID: A string representing the ID of the entity to update.
// - newMetadata: A map containing the new metadata to merge.
//
// Returns:
// - map[string]interface{}: The merged metadata after the update.
// - error: An error if the entity cannot be found or the merge cannot be persisted.
func (l *Blnk) UpdateMetadata(ctx context.Context, entityID string, newMetadata map[string]interface{}) (map[string]interface{}, error) {
	entityType, err := getEntityTypeFromID(entityID)
	if err != nil {
		return nil, err
	}

	switch entityType {
	case "ledgers":
		ledger, err := l.GetLedgerByID(entityID)
		if err != nil {
			return nil, ErrEntityNotFound
		}
		// Only the requested keys are written; the database merges them in one
		// statement. Writing the merged snapshot back would undo a concurrent
		// update to any other key. The reply and the webhook are the note this
		// statement saved, so a key committed before this write is included.
		committed, err := l.datasource.UpdateLedgerMetadata(entityID, newMetadata)
		if err != nil {
			return nil, fmt.Errorf("failed to update metadata: %w", err)
		}

		snapshot := ledgerMetadataSnapshot(ledger, committed)
		l.queueMetadataIndexRefresh(entityType, entityID)
		l.enqueueMetadataUpdatedWebhook(entityType, snapshot)
		return committed, nil

	case "transactions":
		exists, err := l.datasource.TransactionExistsByIDOrParentID(ctx, entityID)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, ErrEntityNotFound
		}

		// allow_overdraft, overdraft_limit, inflight, and atomic decide how a queued transfer
		// executes. They are written from the transaction struct when it is
		// queued. A metadata update must not replace or clear them. The
		// database merge strips the same keys.
		patch := cloneMetadata(newMetadata)
		for _, key := range serverOwnedTransactionFlagKeys {
			delete(patch, key)
		}
		// Recovery uses this link to lock the correct batch and check
		// for rejected siblings, even after Redis markers expire.
		delete(patch, "QUEUED_PARENT_TRANSACTION")
		for _, key := range queueRecoveryMetadataKeys {
			delete(patch, key)
		}

		// Apply metadata updates directly without reading current metadata so
		// child rows keep DB-side JSONB merge behaviour.
		if err := l.updateEntityMetadata(ctx, entityType, entityID, patch); err != nil {
			return nil, fmt.Errorf("failed to update metadata: %w", err)
		}

		snapshot := transactionMetadataSnapshot(entityID, patch)
		l.queueTransactionMetadataIndexRefresh(entityID)
		l.enqueueMetadataUpdatedWebhook(entityType, snapshot)
		return patch, nil

	case "balances":
		balance, err := l.GetBalanceByID(ctx, entityID, nil, false)
		if err != nil {
			return nil, ErrEntityNotFound
		}
		mergedMetadata := mergeMetadata(balance.MetaData, newMetadata)
		// Only the requested keys are written; the database merges them in one
		// statement. Writing the merged snapshot back would undo a concurrent
		// update to any other key. The response is the merge as of the read.
		if err := l.updateEntityMetadata(ctx, entityType, entityID, newMetadata); err != nil {
			return nil, fmt.Errorf("failed to update metadata: %w", err)
		}

		snapshot := balanceMetadataSnapshot(balance, mergedMetadata)
		l.queueMetadataIndexRefresh(entityType, entityID)
		l.enqueueMetadataUpdatedWebhook(entityType, snapshot)
		return mergedMetadata, nil

	case "identities":
		identity, err := l.GetIdentity(entityID)
		if err != nil {
			return nil, ErrEntityNotFound
		}
		// tokenized_fields is owned by field tokenization. A client metadata
		// update must not replace or clear it.
		patch := cloneMetadata(newMetadata)
		delete(patch, "tokenized_fields")
		// Only the requested keys are written; the database merges them in one
		// statement. Writing the merged snapshot back would undo a concurrent
		// update to any other key. The reply and the webhook are the note this
		// statement saved, so a key committed before this write is included.
		committed, err := l.datasource.UpdateIdentityMetadata(entityID, patch)
		if err != nil {
			return nil, fmt.Errorf("failed to update metadata: %w", err)
		}

		snapshot := identityMetadataSnapshot(identity, committed)
		l.queueMetadataIndexRefresh(entityType, entityID)
		l.enqueueMetadataUpdatedWebhook(entityType, snapshot)
		return committed, nil

	default:
		return nil, fmt.Errorf("unsupported entity type: %s", entityType)
	}
}

// mergeMetadata returns a new map with keys from current overwritten by new.
// Neither input map is mutated.
func mergeMetadata(current, new map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(current)+len(new))
	for k, v := range current {
		out[k] = v
	}
	for k, v := range new {
		out[k] = v
	}
	return out
}

// updateEntityMetadata updates the metadata for a specific entity.
// It routes the update operation to the appropriate datasource method based on the entity type.
//
// Parameters:
// - ctx: The context for the operation.
// - entityType: The type of entity being updated.
// - entityID: The ID of the entity being updated.
// - metadata: The new metadata to set.
//
// Returns:
// - error: An error if the update operation fails.
func (l *Blnk) updateEntityMetadata(ctx context.Context, entityType, entityID string, metadata map[string]interface{}) error {
	switch entityType {
	case "ledgers":
		_, err := l.datasource.UpdateLedgerMetadata(entityID, metadata)
		return err

	case "transactions":
		return l.datasource.UpdateTransactionMetadata(ctx, entityID, metadata)

	case "balances":
		return l.datasource.UpdateBalanceMetadata(ctx, entityID, metadata)

	case "identities":
		_, err := l.datasource.UpdateIdentityMetadata(entityID, metadata)
		return err

	default:
		return fmt.Errorf("unsupported entity type: %s", entityType)
	}
}
