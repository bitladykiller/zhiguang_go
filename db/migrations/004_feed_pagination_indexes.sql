SET @ddl = IF(
    EXISTS(SELECT 1 FROM information_schema.statistics
           WHERE table_schema = DATABASE() AND table_name = 'know_posts'
             AND index_name = 'ix_know_posts_public_feed'),
    'DO 0',
    'ALTER TABLE know_posts ADD INDEX ix_know_posts_public_feed (status, visible, publish_time DESC, id DESC), ALGORITHM=INPLACE, LOCK=NONE'
);
PREPARE feed_index FROM @ddl;
EXECUTE feed_index;
DEALLOCATE PREPARE feed_index;

SET @ddl = IF(
    EXISTS(SELECT 1 FROM information_schema.statistics
           WHERE table_schema = DATABASE() AND table_name = 'know_posts'
             AND index_name = 'ix_know_posts_mine_feed'),
    'DO 0',
    'ALTER TABLE know_posts ADD INDEX ix_know_posts_mine_feed (creator_id, status, is_top DESC, create_time DESC, id DESC), ALGORITHM=INPLACE, LOCK=NONE'
);
PREPARE feed_index FROM @ddl;
EXECUTE feed_index;
DEALLOCATE PREPARE feed_index;

SET @ddl = IF(
    EXISTS(SELECT 1 FROM information_schema.statistics
           WHERE table_schema = DATABASE() AND table_name = 'know_posts'
             AND index_name = 'ix_know_posts_home_feed'),
    'DO 0',
    'ALTER TABLE know_posts ADD INDEX ix_know_posts_home_feed (creator_id, status, publish_time DESC, id DESC, visible), ALGORITHM=INPLACE, LOCK=NONE'
);
PREPARE feed_index FROM @ddl;
EXECUTE feed_index;
DEALLOCATE PREPARE feed_index;
