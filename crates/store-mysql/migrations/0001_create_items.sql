CREATE TABLE IF NOT EXISTS items (
    seq_id      BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    id          BINARY(16) NOT NULL,
    name        VARCHAR(255) NOT NULL,
    description TEXT NOT NULL,
    created_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (seq_id),
    UNIQUE KEY uk_items_id (id),
    KEY idx_items_created_id (created_at DESC, id DESC),
    FULLTEXT KEY idx_items_fulltext (name, description)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
