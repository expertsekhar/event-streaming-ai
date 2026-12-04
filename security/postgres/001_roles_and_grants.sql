-- Apply as a database administrator after reviewing the runtime SQL paths.
-- This migration creates NO LOGIN roles. Bind externally authenticated service
-- identities to these roles using your managed PostgreSQL/IAM integration.
BEGIN;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentic_runtime_role') THEN
    CREATE ROLE agentic_runtime_role NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'approval_service_role') THEN
    CREATE ROLE approval_service_role NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'action_gateway_role') THEN
    CREATE ROLE action_gateway_role NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'outbox_relay_role') THEN
    CREATE ROLE outbox_relay_role NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
  END IF;
END $$;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO agentic_runtime_role, approval_service_role,
  action_gateway_role, outbox_relay_role;

-- Runtime reads approval state and writes its own checkpoint tables through
-- the LangGraph PostgresSaver schema. Confirm checkpoint table ownership and
-- migrations for the installed saver version before granting production access.
GRANT SELECT ON approval_requests, approval_decisions TO agentic_runtime_role;
GRANT SELECT, INSERT, UPDATE ON approval_requests TO approval_service_role;
GRANT SELECT, INSERT ON approval_decisions TO approval_service_role;
GRANT SELECT, INSERT ON event_outbox TO approval_service_role;

GRANT SELECT ON approval_requests, approval_decisions TO action_gateway_role;
GRANT SELECT, INSERT ON action_requests TO action_gateway_role;
GRANT SELECT, INSERT ON action_audit TO action_gateway_role;
GRANT SELECT, INSERT ON event_outbox TO action_gateway_role;

GRANT SELECT, UPDATE ON event_outbox TO outbox_relay_role;
GRANT INSERT ON event_outbox_dead_letters TO outbox_relay_role;

-- Sequence grants are intentionally explicit; grant only sequences actually
-- referenced by your schema/functions and migration version.
GRANT USAGE, SELECT ON SEQUENCE action_audit_audit_id_seq TO action_gateway_role;

COMMIT;

-- Important: table grants alone are not a complete production privilege model.
-- Reconcile with the exact PostgresSaver schema, inbox, demo fixture tables,
-- migration owner, RLS/tenant model, and each code path before applying.
-- Prefer a dedicated non-login owner role and separately authenticated LOGIN
-- identities. Never grant application roles membership in owner/superuser roles.
