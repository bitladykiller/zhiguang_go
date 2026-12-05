CREATE TABLE IF NOT EXISTS outbox_dead_letters (
    consumer_group VARBINARY(255) NOT NULL,
    topic VARBINARY(255) NOT NULL,
    partition_id INT NOT NULL,
    message_offset BIGINT NOT NULL,
    message_key LONGBLOB NOT NULL,
    payload LONGBLOB NOT NULL,
    error_message TEXT NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    replayed_at DATETIME(3) NULL,
    PRIMARY KEY (consumer_group, topic, partition_id, message_offset)
) ENGINE=InnoDB;
