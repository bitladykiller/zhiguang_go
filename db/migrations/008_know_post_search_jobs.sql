CREATE TABLE IF NOT EXISTS know_post_search_jobs (
    post_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    next_attempt_at DATETIME(6) NULL,
    KEY ix_know_post_search_due (next_attempt_at, post_id)
) ENGINE=InnoDB;

INSERT INTO know_post_search_jobs (post_id, version, next_attempt_at)
SELECT id, TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)), UTC_TIMESTAMP(6)
FROM know_posts
ON DUPLICATE KEY UPDATE version = know_post_search_jobs.version;
