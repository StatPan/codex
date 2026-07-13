-- Keep the complete append stream separately from the legacy replay history.
-- Existing rows cannot be reconstructed losslessly because the legacy history
-- deliberately omits transient events, so they remain marked incomplete.
ALTER TABLE codex_thread_store_threads
    ADD COLUMN raw_history_complete BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS codex_thread_store_raw_items (
    thread_id TEXT NOT NULL REFERENCES codex_thread_store_threads(thread_id) ON DELETE CASCADE,
    raw_ordinal BIGINT NOT NULL,
    append_id UUID NOT NULL,
    append_item_ordinal INTEGER NOT NULL,
    item JSONB NOT NULL,
    PRIMARY KEY (thread_id, raw_ordinal),
    UNIQUE (thread_id, append_id, append_item_ordinal)
);
