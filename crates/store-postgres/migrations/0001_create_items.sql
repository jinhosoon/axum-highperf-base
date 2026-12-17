CREATE TABLE IF NOT EXISTS items (
    id          UUID PRIMARY KEY,
    name        TEXT NOT NULL,
    description TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    search_tsv  tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('english', coalesce(name, '')), 'A') ||
        setweight(to_tsvector('english', coalesce(description, '')), 'B')
    ) STORED
);

-- Keyset pagination index (matches ORDER BY created_at DESC, id DESC)
CREATE INDEX IF NOT EXISTS idx_items_created_id
    ON items (created_at DESC, id DESC);

-- Full-Text Search GIN index
CREATE INDEX IF NOT EXISTS idx_items_search_tsv_gin
    ON items USING GIN (search_tsv);
