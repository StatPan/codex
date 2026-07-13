CREATE TABLE IF NOT EXISTS codex_thread_store_threads (
    thread_id TEXT PRIMARY KEY,
    thread JSONB NOT NULL,
    memory_mode TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS codex_thread_store_items (
    thread_id TEXT NOT NULL REFERENCES codex_thread_store_threads(thread_id) ON DELETE CASCADE,
    ordinal BIGINT NOT NULL,
    item JSONB NOT NULL,
    PRIMARY KEY (thread_id, ordinal)
);

CREATE TABLE IF NOT EXISTS codex_thread_store_appends (
    thread_id TEXT NOT NULL REFERENCES codex_thread_store_threads(thread_id) ON DELETE CASCADE,
    append_id UUID NOT NULL,
    items JSONB NOT NULL,
    PRIMARY KEY (thread_id, append_id)
);
