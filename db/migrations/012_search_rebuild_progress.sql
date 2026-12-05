CREATE TABLE IF NOT EXISTS know_post_search_rebuild_progress (
    id TINYINT NOT NULL PRIMARY KEY,
    previous_index VARCHAR(255) NOT NULL DEFAULT '',
    cursor_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    indexed_count BIGINT UNSIGNED NOT NULL DEFAULT 0
) ENGINE=InnoDB;

INSERT IGNORE INTO know_post_search_rebuild_progress (id) VALUES (1);
