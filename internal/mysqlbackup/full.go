package mysqlbackup

import (
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

func replicaStatus(ctx context.Context, conn *sql.Conn) (map[string]string, error) {
	rows, err := conn.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, errors.Join(errors.New("replica status unavailable"), rows.Err())
	}
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	values, args := make([]sql.NullString, len(columns)), make([]any, len(columns))
	for i := range values {
		args[i] = &values[i]
	}
	if err := rows.Scan(args...); err != nil {
		return nil, err
	}
	if rows.Next() {
		return nil, errors.New("backup requires a single replication channel")
	}
	status := make(map[string]string, len(columns))
	for i, name := range columns {
		status[name] = values[i].String
	}
	return status, rows.Err()
}

type replicaPause struct {
	Paused bool `json:"paused"`
}

func fullBackup(ctx context.Context, repo repository, source server) error {
	return fullForDay(ctx, repo, source, "")
}

func fullForDay(ctx context.Context, repo repository, source server, day string) error {
	conn, closeConn, err := source.connect(ctx)
	if err != nil {
		return err
	}
	defer closeConn()
	if err := lock(ctx, conn, "zhiguang-full-backup"); err != nil {
		return err
	}
	id, err := source.id(ctx, conn)
	if err != nil {
		return err
	}
	if day != "" {
		var existing manifest
		_, err := repo.readJSON(ctx, dailyKey(day), &existing)
		if err == nil && existing.Scope != instanceScope {
			return errors.New("daily manifest is not an instance backup; configure a new BACKUP_PREFIX")
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	var failures []error
	for _, address := range strings.Split(os.Getenv("BACKUP_REPLICAS"), ",") {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if err := snapshot(ctx, repo, mysqlServer(address, "REPLICA"), id, day); err == nil {
			return nil
		} else {
			failures = append(failures, fmt.Errorf("%s: %w", address, err))
		}
	}
	return errors.Join(append(failures, errors.New("no replica completed a full backup"))...)
}

func backupReplica(ctx context.Context, replica server) (*sql.Conn, func(), string, error) {
	conn, closeConn, err := replica.connect(ctx)
	if err != nil {
		return nil, nil, "", err
	}
	var id, scheduler string
	var readOnly bool
	var workers int
	err = conn.QueryRowContext(ctx, "SELECT @@server_uuid, @@super_read_only, @@replica_parallel_workers, @@event_scheduler").Scan(&id, &readOnly, &workers, &scheduler)
	if err == nil && (!readOnly || workers > 1) {
		err = errors.New("expected a super-read-only replica with at most one replication worker")
	}
	if err == nil {
		err = lock(ctx, conn, "zhiguang-replica-backup")
	}
	if err == nil && scheduler == "ON" {
		err = errors.New("instance backup requires event_scheduler OFF on the replica")
	}
	if err != nil {
		closeConn()
		return nil, nil, "", err
	}
	return conn, closeConn, id, nil
}

func resumeReplica(ctx context.Context, repo repository, conn *sql.Conn, key string) error {
	var paused replicaPause
	etag, err := repo.readJSON(ctx, key, &paused)
	if errors.Is(err, os.ErrNotExist) || (err == nil && !paused.Paused) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "START REPLICA SQL_THREAD"); err != nil {
		return err
	}
	return repo.writeJSON(ctx, key, replicaPause{}, etag)
}

func reconcileReplicas(ctx context.Context, repo repository, sourceAddress string) error {
	var failures []error
	for _, address := range strings.Split(os.Getenv("BACKUP_REPLICAS"), ",") {
		if address = strings.TrimSpace(address); address == "" || address == sourceAddress {
			continue
		}
		conn, done, id, err := backupReplica(ctx, mysqlServer(address, "REPLICA"))
		if err == nil {
			err = resumeReplica(ctx, repo, conn, "replicas/"+id+".json")
			done()
		}
		if err != nil && !errors.Is(err, errBusy) {
			failures = append(failures, fmt.Errorf("resume %s: %w", address, err))
		}
	}
	return errors.Join(failures...)
}

func snapshot(ctx context.Context, repo repository, replica server, source, day string) error {
	dir, err := os.MkdirTemp("", "mysql-full-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	file := filepath.Join(dir, "full.sql.gz")
	start, err := dumpReplica(ctx, repo, replica, source, file)
	if err != nil {
		return err
	}
	key := "full/" + uuid.NewString()
	object, err := repo.upload(ctx, key+"/dump.sql.gz", file)
	if err != nil {
		return err
	}
	saved := manifest{Scope: instanceScope, Source: source, At: time.Now().UTC(), Start: start, Dump: object}
	if day != "" {
		key = dailyKey(day)
	} else {
		key += ".json"
	}
	if err := repo.writeJSON(ctx, key, saved, ""); err != nil {
		return err
	}
	log.Printf("full backup verified: %s at %s:%d", key, start.File, start.Pos)
	return nil
}

func dumpReplica(ctx context.Context, repo repository, replica server, source, file string) (start position, result error) {
	conn, closeConn, id, err := backupReplica(ctx, replica)
	if err != nil {
		return start, err
	}
	defer closeConn()
	key := "replicas/" + id + ".json"
	if err := resumeReplica(ctx, repo, conn, key); err != nil {
		return start, err
	}
	state, err := replicaStatus(ctx, conn)
	if err != nil {
		return start, err
	}
	lag, lagErr := strconv.Atoi(state["Seconds_Behind_Source"])
	if state["Source_UUID"] != source || state["Replica_IO_Running"] != "Yes" ||
		state["Replica_SQL_Running"] != "Yes" || lagErr != nil || lag > 30 {
		return start, errors.New("replica source mismatch, replication stopped, or delay over 30 seconds")
	}
	for _, filter := range []string{"Replicate_Do_DB", "Replicate_Ignore_DB", "Replicate_Do_Table",
		"Replicate_Ignore_Table", "Replicate_Wild_Do_Table", "Replicate_Wild_Ignore_Table", "Replicate_Rewrite_DB"} {
		if state[filter] != "" {
			return start, fmt.Errorf("instance backup requires unfiltered replication: %s", filter)
		}
	}
	var marker replicaPause
	etag, err := repo.readJSON(ctx, key, &marker)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return start, err
	}
	if err := repo.writeJSON(ctx, key, replicaPause{true}, etag); err != nil {
		return start, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		// The lock still belongs to this connection. Resume even if S3 is down.
		_, err := conn.ExecContext(cleanup, "START REPLICA SQL_THREAD")
		if err == nil {
			err = resumeReplica(cleanup, repo, conn, key)
		}
		result = errors.Join(result, err)
	}()
	if _, err := conn.ExecContext(ctx, "STOP REPLICA SQL_THREAD"); err != nil {
		return start, err
	}
	state, err = replicaStatus(ctx, conn)
	if err != nil {
		return start, err
	}
	start.File = state["Relay_Source_Log_File"]
	start.Pos, err = strconv.ParseInt(state["Exec_Source_Log_Pos"], 10, 64)
	if err != nil || start.Pos < 4 || !logFileName.MatchString(start.File) {
		return start, errors.New("invalid snapshot coordinates")
	}
	f, err := os.Create(file)
	if err != nil {
		return start, err
	}
	z := gzip.NewWriter(f)
	cmd := replica.command(ctx, "mysqldump", "--all-databases", "--single-transaction", "--quick",
		"--routines", "--events", "--triggers", "--flush-privileges", "--set-gtid-purged=OFF",
		"--ignore-table=mysql.slave_master_info", "--ignore-table=mysql.slave_relay_log_info",
		"--ignore-table=mysql.slave_worker_info", "--skip-column-statistics")
	cmd.Stdout = z
	dumpErr := cmd.Run()
	return start, errors.Join(dumpErr, z.Close(), f.Close())
}
