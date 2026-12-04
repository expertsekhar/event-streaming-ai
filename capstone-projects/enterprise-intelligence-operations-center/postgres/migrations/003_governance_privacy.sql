-- Phase 21 governance metadata and privacy-request workflow tables.
-- This stores workflow metadata only; it does not erase source or derived data.
BEGIN;
CREATE TABLE IF NOT EXISTS governed_data_assets (
 asset_id TEXT PRIMARY KEY, asset_name TEXT NOT NULL, owner_id TEXT NOT NULL,
 steward_id TEXT NOT NULL, system_of_record TEXT NOT NULL, business_purpose TEXT NOT NULL,
 classification TEXT NOT NULL CHECK (classification IN ('PUBLIC','INTERNAL','CONFIDENTIAL','RESTRICTED')),
 contains_personal_data BOOLEAN NOT NULL DEFAULT FALSE, retention_policy_id TEXT NOT NULL,
 access_policy_id TEXT NOT NULL, schema_version TEXT NOT NULL, lineage_namespace TEXT,
 lineage_dataset TEXT, last_reviewed_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS privacy_requests (
 request_id UUID PRIMARY KEY, case_reference TEXT NOT NULL UNIQUE,
 request_type TEXT NOT NULL CHECK (request_type IN ('ACCESS','CORRECTION','ERASURE','RESTRICTION','OTHER')),
 subject_reference TEXT NOT NULL,
 status TEXT NOT NULL CHECK (status IN ('RECEIVED','IDENTITY_VERIFICATION','ASSESSMENT','APPROVED','IN_PROGRESS','COMPLETED','REJECTED','ON_HOLD')),
 received_at TIMESTAMPTZ NOT NULL DEFAULT now(), due_at TIMESTAMPTZ,
 legal_hold BOOLEAN NOT NULL DEFAULT FALSE, decision_reason TEXT, closed_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS privacy_request_tasks (
 task_id UUID PRIMARY KEY, request_id UUID NOT NULL REFERENCES privacy_requests(request_id),
 asset_id TEXT NOT NULL REFERENCES governed_data_assets(asset_id),
 action TEXT NOT NULL CHECK (action IN ('DISCOVER','RESTRICT','CORRECT','ERASE','VERIFY','BACKUP_EXPIRY_REVIEW')),
 status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','COMPLETED','FAILED','BLOCKED')),
 idempotency_key TEXT NOT NULL UNIQUE, evidence_reference TEXT, completed_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS governance_audit (
 audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, actor_reference TEXT NOT NULL,
 action TEXT NOT NULL, object_type TEXT NOT NULL, object_reference TEXT NOT NULL,
 policy_version TEXT, outcome TEXT NOT NULL, evidence_reference TEXT,
 occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_privacy_requests_status_due ON privacy_requests(status, due_at);
CREATE INDEX IF NOT EXISTS idx_privacy_tasks_request_status ON privacy_request_tasks(request_id, status);
CREATE INDEX IF NOT EXISTS idx_governed_assets_classification ON governed_data_assets(classification, contains_personal_data);
CREATE OR REPLACE FUNCTION reject_governance_audit_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'governance audit rows are append-only'; END;
$$;
DROP TRIGGER IF EXISTS governance_audit_no_update ON governance_audit;
CREATE TRIGGER governance_audit_no_update BEFORE UPDATE OR DELETE ON governance_audit
 FOR EACH ROW EXECUTE FUNCTION reject_governance_audit_mutation();
COMMIT;
-- Apply as a migration owner. Grant service-specific privileges after reviewing
-- actual transitions and deployment IAM. Do not grant blanket DELETE to workers.
