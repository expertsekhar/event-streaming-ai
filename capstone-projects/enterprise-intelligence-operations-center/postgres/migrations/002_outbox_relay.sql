-- Phase 15: leased outbox relay, bounded retries, dead letters, and consumer inbox.
BEGIN;

ALTER TABLE event_outbox
    ADD COLUMN IF NOT EXISTS lock_owner TEXT,
    ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 12;

CREATE TABLE IF NOT EXISTS event_outbox_dead_letters (
    event_id UUID PRIMARY KEY,
    topic TEXT NOT NULL,
    message_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    attempts INTEGER NOT NULL,
    last_error TEXT,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS consumer_inbox (
    consumer_name TEXT NOT NULL,
    event_id TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE INDEX IF NOT EXISTS idx_event_outbox_ready
    ON event_outbox(next_attempt_at, created_at)
    WHERE published_at IS NULL;

COMMIT;
