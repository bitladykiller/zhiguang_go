CREATE TABLE IF NOT EXISTS know_post_search_rebuild (
    id TINYINT NOT NULL PRIMARY KEY,
    target_index VARCHAR(255) NOT NULL
) ENGINE=InnoDB;
