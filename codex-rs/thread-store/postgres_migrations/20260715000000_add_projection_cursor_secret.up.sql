ALTER TABLE codex_thread_store_threads
    ADD COLUMN projection_cursor_secret UUID;

UPDATE codex_thread_store_threads
SET projection_cursor_secret = gen_random_uuid()
WHERE projection_cursor_secret IS NULL;

ALTER TABLE codex_thread_store_threads
    ALTER COLUMN projection_cursor_secret SET DEFAULT gen_random_uuid(),
    ALTER COLUMN projection_cursor_secret SET NOT NULL;
