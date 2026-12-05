CREATE TABLE IF NOT EXISTS know_post_video_uploads (
    id CHAR(36) CHARACTER SET ascii PRIMARY KEY,
    post_id BIGINT UNSIGNED NOT NULL,
    owner_id BIGINT UNSIGNED NOT NULL,
    active_slot TINYINT UNSIGNED NULL DEFAULT 1,
    manifest_id CHAR(64) CHARACTER SET ascii NOT NULL,
    manifest JSON NOT NULL,
    size_bytes BIGINT NOT NULL,
    part_size BIGINT NOT NULL,
    object_key VARCHAR(160) CHARACTER SET ascii NOT NULL,
    storage_upload_id VARCHAR(256) CHARACTER SET ascii NOT NULL DEFAULT '',
    state VARCHAR(16) CHARACTER SET ascii NOT NULL,
    completion_parts JSON NULL,
    last_error VARCHAR(255) NOT NULL DEFAULT '',
    expires_at DATETIME(6) NOT NULL,
    next_attempt_at DATETIME(6) NULL,
    lease_until DATETIME(6) NULL,
    lease_version BIGINT UNSIGNED NOT NULL DEFAULT 0,
    cleanup_recheck BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY uq_video_upload_slot (post_id, active_slot),
    UNIQUE KEY uq_video_upload_object (object_key),
    KEY idx_video_upload_jobs (next_attempt_at, lease_until, id),
    KEY idx_video_upload_owner (owner_id, active_slot)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS know_post_videos (
    id CHAR(36) CHARACTER SET ascii PRIMARY KEY,
    post_id BIGINT UNSIGNED NOT NULL,
    object_key VARCHAR(160) CHARACTER SET ascii NOT NULL,
    size_bytes BIGINT NOT NULL,
    duration_ms BIGINT NOT NULL,
    etag VARCHAR(128) CHARACTER SET ascii NOT NULL,
    UNIQUE KEY uq_know_post_video (post_id),
    UNIQUE KEY uq_know_post_video_object (object_key)
) ENGINE=InnoDB;
