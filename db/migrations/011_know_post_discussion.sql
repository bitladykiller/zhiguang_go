CREATE TABLE IF NOT EXISTS know_post_comments (
    id BIGINT UNSIGNED PRIMARY KEY,
    post_id BIGINT UNSIGNED NOT NULL,
    author_id BIGINT UNSIGNED NOT NULL,
    root_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
    reply_to_id BIGINT UNSIGNED NULL,
    request_id CHAR(36) CHARACTER SET ascii NOT NULL,
    body VARCHAR(2000) NOT NULL,
    notify_to BIGINT UNSIGNED NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uq_comment_request (author_id, request_id),
    KEY ix_comment_thread (post_id, root_id, id),
    KEY ix_comment_pending (notify_to, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS comment_notifications (
    comment_id BIGINT UNSIGNED PRIMARY KEY,
    recipient_id BIGINT UNSIGNED NOT NULL,
    read_at TIMESTAMP(3) NULL,
    KEY ix_comment_inbox (recipient_id, comment_id)
) ENGINE=InnoDB;
