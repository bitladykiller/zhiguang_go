-- 摘要生成是 outbox 派生任务；source_event_id 必须是 outbox.id，
-- 这样 Kafka 的至少一次重投不会重复创建任务。
CREATE TABLE IF NOT EXISTS llm_summary_jobs (
    source_event_id BIGINT UNSIGNED NOT NULL COMMENT '产生任务的 outbox.id（幂等键）',
    post_id BIGINT UNSIGNED NOT NULL COMMENT '待摘要知文 ID',
    status VARCHAR(32) NOT NULL DEFAULT 'pending' COMMENT 'pending/processing/succeeded/retry',
    attempt_count INT UNSIGNED NOT NULL DEFAULT 0,
    available_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    locked_until DATETIME(3) NULL DEFAULT NULL,
    last_error TEXT NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (source_event_id),
    KEY ix_llm_summary_jobs_claim (status, available_at, locked_until),
    KEY ix_llm_summary_jobs_post (post_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
