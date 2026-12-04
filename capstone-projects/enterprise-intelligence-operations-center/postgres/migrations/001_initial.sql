-- Phase 14 PostgreSQL persistence schema. Apply with a migration runner or psql.
BEGIN;

CREATE TABLE IF NOT EXISTS workflow_checkpoints_meta (
    checkpoint_key TEXT PRIMARY KEY,
    workflow_name TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS approval_requests (
    case_id TEXT PRIMARY KEY,
    request_id UUID NOT NULL UNIQUE,
    order_id TEXT NOT NULL,
    required_role TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','REJECTED')),
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS approval_decisions (
    event_id UUID PRIMARY KEY,
    case_id TEXT NOT NULL UNIQUE REFERENCES approval_requests(case_id),
    decision TEXT NOT NULL CHECK (decision IN ('APPROVED','REJECTED')),
    actor_id TEXT NOT NULL,
    actor_role TEXT NOT NULL,
    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
    decided_at TIMESTAMPTZ NOT NULL,
    event_json JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS action_requests (
    request_id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    payload_hash TEXT NOT NULL,
    case_id TEXT NOT NULL,
    approval_event_id UUID NOT NULL REFERENCES approval_decisions(event_id),
    order_id TEXT NOT NULL,
    action TEXT NOT NULL,
    requested_by TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('SUCCEEDED','COMPENSATED','FAILED')),
    result_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS action_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id UUID NOT NULL REFERENCES action_requests(request_id),
    case_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    details_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS event_outbox (
    event_id UUID PRIMARY KEY,
    topic TEXT NOT NULL,
    message_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS idx_event_outbox_pending
    ON event_outbox(created_at) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_action_audit_case_time
    ON action_audit(case_id, created_at);

CREATE OR REPLACE FUNCTION reject_audit_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit rows are append-only';
END;
$$;

DROP TRIGGER IF EXISTS action_audit_no_update ON action_audit;
CREATE TRIGGER action_audit_no_update BEFORE UPDATE OR DELETE ON action_audit
    FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

COMMIT;
