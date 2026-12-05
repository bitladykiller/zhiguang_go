CREATE TABLE IF NOT EXISTS engagement_relations (
    entity_type VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    entity_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    metric VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    liked_at BIGINT NOT NULL,
    PRIMARY KEY (entity_type, entity_id, metric, user_id),
    KEY ix_engagement_time (entity_type, entity_id, metric, liked_at DESC, user_id DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS engagement_counts (
    entity_type VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    entity_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    metric VARCHAR(4) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    total BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (entity_type, entity_id, metric)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS engagement_offsets (
    partition_id INT NOT NULL PRIMARY KEY,
    next_offset BIGINT NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS engagement_receipts (
    receipt_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS engagement_migration (
    id INT NOT NULL PRIMARY KEY
) ENGINE=InnoDB;
