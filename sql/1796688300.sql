-- +migrate Up
ALTER TABLE blnk.reconciliations
    ADD COLUMN result_validation TEXT CHECK (result_validation IN ('valid', 'inconsistent', 'empty'));

-- +migrate StatementBegin
CREATE FUNCTION blnk.guard_finalized_reconciliation_results() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    old_run TEXT;
    new_run TEXT;
    validation TEXT;
BEGIN
    IF TG_OP <> 'INSERT' THEN old_run := OLD.reconciliation_id; END IF;
    IF TG_OP <> 'DELETE' THEN new_run := NEW.reconciliation_id; END IF;
    FOR validation IN
        SELECT result_validation FROM blnk.reconciliations
        WHERE reconciliation_id IN (old_run, new_run)
        ORDER BY id FOR SHARE
    LOOP
        IF validation = 'valid' THEN
            RAISE EXCEPTION 'Cannot change validated reconciliation results';
        END IF;
    END LOOP;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
-- +migrate StatementEnd

CREATE TRIGGER guard_finalized_matches
    BEFORE INSERT OR UPDATE OR DELETE ON blnk.matches
    FOR EACH ROW EXECUTE FUNCTION blnk.guard_finalized_reconciliation_results();
CREATE TRIGGER guard_finalized_unmatched
    BEFORE INSERT OR UPDATE OR DELETE ON blnk.unmatched
    FOR EACH ROW EXECUTE FUNCTION blnk.guard_finalized_reconciliation_results();

-- +migrate StatementBegin
CREATE FUNCTION blnk.guard_finalized_reconciliation_upload() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    old_upload TEXT;
    new_upload TEXT;
    lock_key BIGINT;
BEGIN
    IF TG_OP <> 'INSERT' THEN old_upload := OLD.upload_id; END IF;
    IF TG_OP <> 'DELETE' THEN new_upload := NEW.upload_id; END IF;
    -- Serialize with finalization, even if this upload has no runs yet.
    FOR lock_key IN
        SELECT DISTINCT hashtextextended('blnk.reconciliation.upload:' || upload_id, 0)
        FROM unnest(ARRAY[old_upload, new_upload]) AS uploads(upload_id)
        WHERE upload_id IS NOT NULL
        ORDER BY 1
    LOOP
        PERFORM pg_advisory_xact_lock_shared(lock_key);
    END LOOP;
    IF EXISTS (
        SELECT 1 FROM blnk.reconciliations
        WHERE upload_id IN (old_upload, new_upload) AND result_validation = 'valid'
    ) THEN
        RAISE EXCEPTION 'Cannot change an upload with validated reconciliation results';
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
-- +migrate StatementEnd

CREATE TRIGGER guard_finalized_external_transactions
    BEFORE INSERT OR UPDATE OR DELETE ON blnk.external_transactions
    FOR EACH ROW EXECUTE FUNCTION blnk.guard_finalized_reconciliation_upload();

-- +migrate Down
DROP TRIGGER guard_finalized_external_transactions ON blnk.external_transactions;
DROP TRIGGER guard_finalized_unmatched ON blnk.unmatched;
DROP TRIGGER guard_finalized_matches ON blnk.matches;
DROP FUNCTION blnk.guard_finalized_reconciliation_upload();
DROP FUNCTION blnk.guard_finalized_reconciliation_results();
ALTER TABLE blnk.reconciliations DROP COLUMN result_validation;
