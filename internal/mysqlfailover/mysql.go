package mysqlfailover

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
)

type mysqlNode struct {
	name, uuid, source, retrieved, executed                  string
	conn                                                     *sql.Conn
	readOnly, hasChannel, autoPosition, healthy, replicating bool
}

func (c *controller) open(ctx context.Context, name string) (*mysqlNode, func(), error) {
	return openNode(ctx, name, c.password)
}

// Ready checks that the stable endpoint accepts a writable MySQL connection.
func Ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	node, closeNode, err := openNode(ctx, "127.0.0.1", os.Getenv("MYSQL_ROOT_PASSWORD"))
	if err != nil {
		return err
	}
	defer closeNode()
	if node.readOnly || node.hasChannel {
		return errors.New("writer is not ready")
	}
	return nil
}

func openNode(ctx context.Context, name, password string) (*mysqlNode, func(), error) {
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd = "tcp", name+":3306", "root", password
	cfg.TLSConfig, cfg.Timeout = "skip-verify", time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	closeNode := func() { conn.Close(); db.Close() }
	n := &mysqlNode{name: name, conn: conn}
	var gtid string
	var logging bool
	err = conn.QueryRowContext(ctx, `SELECT @@server_uuid, @@super_read_only, @@gtid_mode,
		@@log_bin AND @@log_replica_updates, @@global.gtid_executed`).Scan(&n.uuid, &n.readOnly, &gtid, &logging, &n.executed)
	if err == nil && (gtid != "ON" || !logging) {
		err = errors.New("GTID and replica binary logging are required")
	}
	if err == nil {
		err = n.readChannel(ctx)
	}
	if err != nil {
		closeNode()
		return nil, nil, err
	}
	return n, closeNode, nil
}

func (n *mysqlNode) readChannel(ctx context.Context) error {
	var filters, channels int
	err := n.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.replication_connection_configuration`).Scan(&channels)
	if err != nil || channels == 0 {
		return err
	}
	if channels != 1 {
		return errors.New("expected one replication channel")
	}
	n.hasChannel = true
	err = n.conn.QueryRowContext(ctx, `
SELECT s.SOURCE_UUID, s.RECEIVED_TRANSACTION_SET, c.AUTO_POSITION = 1,
    s.SERVICE_STATE = 'ON' AND a.SERVICE_STATE = 'ON',
    NOT EXISTS (
      SELECT 1 FROM performance_schema.replication_applier_status_by_worker WHERE LAST_ERROR_NUMBER <> 0
    ) AND NOT EXISTS (
      SELECT 1 FROM performance_schema.replication_applier_status_by_coordinator WHERE LAST_ERROR_NUMBER <> 0
    ),
    (SELECT COUNT(*) FROM performance_schema.replication_applier_filters) +
    (SELECT COUNT(*) FROM performance_schema.replication_applier_global_filters)
FROM performance_schema.replication_connection_status s
JOIN performance_schema.replication_connection_configuration c USING (CHANNEL_NAME)
JOIN performance_schema.replication_applier_status a USING (CHANNEL_NAME)
WHERE s.CHANNEL_NAME = ''`).Scan(&n.source, &n.retrieved, &n.autoPosition, &n.replicating, &n.healthy, &filters)
	if err == nil && filters != 0 {
		return errors.New("replication filters are unsupported")
	}
	return err
}

func (n *mysqlNode) isReplicaOf(source string) bool {
	return n.readOnly && n.hasChannel && n.autoPosition && n.healthy && n.source == source
}

func (n *mysqlNode) exec(ctx context.Context, query string) error {
	_, err := n.conn.ExecContext(ctx, query)
	return err
}

func (n *mysqlNode) drain(ctx context.Context) error {
	for _, query := range []string{"STOP REPLICA IO_THREAD", "START REPLICA SQL_THREAD"} {
		if err := n.exec(ctx, query); err != nil {
			return err
		}
	}
	if err := n.readChannel(ctx); err != nil {
		return err
	}
	if n.retrieved != "" {
		var result int
		if err := n.conn.QueryRowContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 8)", n.retrieved).Scan(&result); err != nil {
			return err
		}
		if result != 0 {
			return errors.New("relay log did not finish applying")
		}
	}
	return n.conn.QueryRowContext(ctx, "SELECT @@global.gtid_executed").Scan(&n.executed)
}

func (n *mysqlNode) lockBackup(ctx context.Context) error {
	var held bool
	if err := n.conn.QueryRowContext(ctx, "SELECT GET_LOCK('zhiguang-replica-backup', 0)").Scan(&held); err != nil {
		return err
	}
	if !held {
		return errors.New("replica full backup is in progress")
	}
	return nil
}

func (n *mysqlNode) contains(ctx context.Context, gtids string) (bool, error) {
	var subset bool
	err := n.conn.QueryRowContext(ctx, "SELECT GTID_SUBSET(?, ?)", gtids, n.executed).Scan(&subset)
	return subset, err
}

func bestReplica(ctx context.Context, nodes []*mysqlNode) (*mysqlNode, error) {
	for _, candidate := range nodes {
		containsAll := true
		for _, peer := range nodes {
			contains, err := candidate.contains(ctx, peer.executed)
			if err != nil {
				return nil, err
			}
			containsAll = containsAll && contains
		}
		if containsAll {
			return candidate, nil
		}
	}
	return nil, errors.New("replica GTID histories diverged")
}

func (n *mysqlNode) detach(ctx context.Context) error {
	if !n.hasChannel {
		return nil
	}
	if err := n.exec(ctx, "STOP REPLICA"); err != nil {
		return err
	}
	return n.exec(ctx, "RESET REPLICA ALL")
}

func (c *controller) follow(ctx context.Context, replica, primary *mysqlNode) error {
	var canFollow bool
	err := primary.conn.QueryRowContext(ctx, "SELECT GTID_SUBSET(@@global.gtid_purged, ?)", replica.executed).Scan(&canFollow)
	if err != nil {
		return err
	}
	if !canFollow {
		return errors.New("new primary purged transactions needed by replica")
	}
	if err := replica.exec(ctx, "STOP REPLICA"); err != nil {
		return err
	}
	return replica.exec(ctx, fmt.Sprintf(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s',
		SOURCE_USER='zg_failover_repl', SOURCE_PASSWORD='%s', SOURCE_SSL=1,
		SOURCE_AUTO_POSITION=1, SOURCE_CONNECT_RETRY=2`, primary.name, c.replication))
}
