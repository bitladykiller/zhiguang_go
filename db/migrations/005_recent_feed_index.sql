SET @ddl = IF(
    EXISTS(SELECT 1 FROM information_schema.statistics
           WHERE table_schema = DATABASE() AND table_name = 'know_posts'
             AND index_name = 'ix_know_posts_recent_feed'),
    'DO 0',
    'ALTER TABLE know_posts ADD INDEX ix_know_posts_recent_feed (status, publish_time DESC, id DESC, visible, creator_id), ALGORITHM=INPLACE, LOCK=NONE'
);
PREPARE feed_index FROM @ddl;
EXECUTE feed_index;
DEALLOCATE PREPARE feed_index;
