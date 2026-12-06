package mysqlbackup

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"time"
)

const checkpointKey = "archive/checkpoint.json"

type checkpoint struct {
	Source  string    `json:"source_uuid"`
	Next    string    `json:"next_file"`
	Through time.Time `json:"observed_through"`
}

type archivedLog struct {
	Source string   `json:"source_uuid"`
	File   string   `json:"file"`
	Next   string   `json:"next_file"`
	Object artifact `json:"object"`
}

var logFileName = regexp.MustCompile(`^([a-zA-Z0-9_-]+)\.([0-9]{6,})$`)

func adjacent(file, next string) bool {
	a, b := logFileName.FindStringSubmatch(file), logFileName.FindStringSubmatch(next)
	if a == nil || b == nil || a[1] != b[1] {
		return false
	}
	n, e1 := strconv.ParseUint(a[2], 10, 32)
	m, e2 := strconv.ParseUint(b[2], 10, 32)
	return e1 == nil && e2 == nil && n+1 == m
}

func logKey(id, file string) string { return "archive/" + id + "/" + file }

func (s server) id(ctx context.Context, conn *sql.Conn) (string, error) {
	var id, gtid, format string
	var readOnly bool
	err := conn.QueryRowContext(ctx, "SELECT @@server_uuid, @@gtid_mode, @@read_only, @@binlog_format").Scan(&id, &gtid, &readOnly, &format)
	if err != nil {
		return "", err
	}
	if readOnly || format != "ROW" || (gtid != "OFF" && gtid != "ON") {
		return "", errors.New("archive source must be writable with ROW binlog and stable GTID mode")
	}
	if s.expectedUUID != "" && (id != s.expectedUUID || gtid != "ON") {
		return "", errors.New("archive source UUID or GTID mode differs from failover topology")
	}
	var file, includeDB, excludeDB, executedGTIDs string
	var offset uint64
	err = conn.QueryRowContext(ctx, "SHOW MASTER STATUS").Scan(&file, &offset, &includeDB, &excludeDB, &executedGTIDs)
	if err != nil {
		return "", fmt.Errorf("read source binlog settings: %w", err)
	}
	if includeDB != "" || excludeDB != "" {
		return "", errors.New("instance backup requires unfiltered source binlogs")
	}
	return id, nil
}

type binaryLog struct {
	name string
	size int64
}

func listLogs(ctx context.Context, conn *sql.Conn) ([]binaryLog, error) {
	rows, err := conn.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var logs []binaryLog
	for rows.Next() {
		var l binaryLog
		var encrypted string
		if err := rows.Scan(&l.name, &l.size, &encrypted); err != nil {
			return nil, err
		}
		if encrypted != "No" || !logFileName.MatchString(l.name) {
			return nil, errors.New("unsupported encrypted binlog or file name")
		}
		logs = append(logs, l)
	}
	return logs, rows.Err()
}

func archiveOnce(ctx context.Context, repo repository, source server) error {
	conn, closeConn, err := source.connect(ctx)
	if err != nil {
		return err
	}
	defer closeConn()
	if err := lock(ctx, conn, "zhiguang-binlog-archive"); err != nil {
		return err
	}
	id, err := source.id(ctx, conn)
	if err != nil {
		return err
	}
	var state checkpoint
	etag, err := repo.readJSON(ctx, checkpointKey, &state)
	observed := time.Now().UTC()
	if errors.Is(err, os.ErrNotExist) {
		logs, listErr := listLogs(ctx, conn)
		if listErr != nil {
			return listErr
		}
		if len(logs) == 0 {
			return errors.New("source has no binary logs")
		}
		state = checkpoint{Source: id, Next: logs[0].name}
		etag, err = repo.replaceJSON(ctx, checkpointKey, state, "")
	}
	if err != nil {
		return err
	}
	if state.Source != id {
		return errors.New("source UUID changed; archive stopped")
	}
	if _, err := conn.ExecContext(ctx, "FLUSH BINARY LOGS"); err != nil {
		return err
	}
	logs, err := listLogs(ctx, conn)
	if err != nil {
		return err
	}
	start := -1
	for i, file := range logs {
		if file.name == state.Next {
			start = i
			break
		}
	}
	if start == -1 || start >= len(logs)-1 {
		return fmt.Errorf("archive gap or source logs reset at %s", state.Next)
	}
	dir, err := os.MkdirTemp("", "mysql-archive-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	for i := start; i < len(logs)-1; i++ {
		file, next := logs[i], logs[i+1].name
		if !adjacent(file.name, next) {
			return fmt.Errorf("nonconsecutive binlogs: %s, %s", file.name, next)
		}
		if err := archiveFile(ctx, repo, source, state.Source, dir, file, next); err != nil {
			return err
		}
		state.Next = next
		if i == len(logs)-2 {
			state.Through = observed
		}
		etag, err = repo.replaceJSON(ctx, checkpointKey, state, etag)
		if err != nil {
			return err
		}
	}
	log.Printf("archive confirmed through %s, next %s", state.Through.Format(time.RFC3339), state.Next)
	return nil
}

func archiveFile(ctx context.Context, repo repository, source server, id, dir string, file binaryLog, next string) error {
	key := logKey(id, file.name)
	var saved archivedLog
	_, err := repo.readJSON(ctx, key+".json", &saved)
	if err == nil {
		if saved.Source != id || saved.File != file.name || saved.Next != next || saved.Object.Size != file.size {
			return fmt.Errorf("archived log conflicts with source at %s", file.name)
		}
		return repo.download(ctx, saved.Object, filepath.Join(dir, file.name))
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	cmd := source.command(ctx, "mysqlbinlog", "--read-from-remote-server", "--raw",
		"--result-file="+dir+"/", file.name)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("fetch %s: %w", file.name, err)
	}
	local := filepath.Join(dir, file.name)
	info, err := os.Stat(local)
	if err != nil || info.Size() != file.size {
		return fmt.Errorf("incomplete binlog %s: %v", file.name, err)
	}
	if err := exec.CommandContext(ctx, "mysqlbinlog", "--verify-binlog-checksum", local).Run(); err != nil {
		return fmt.Errorf("verify %s: %w", file.name, err)
	}
	object, err := repo.upload(ctx, key, local)
	if err != nil {
		return err
	}
	if err := os.Remove(local); err != nil {
		return err
	}
	return repo.writeJSON(ctx, key+".json", archivedLog{id, file.name, next, object}, "")
}

func status(ctx context.Context, repo repository, source server) error {
	var state checkpoint
	if _, err := repo.readJSON(ctx, checkpointKey, &state); err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(state); err != nil {
		return err
	}
	conn, closeConn, err := source.connect(ctx)
	if err != nil {
		return err
	}
	defer closeConn()
	id, err := source.id(ctx, conn)
	if err != nil {
		return err
	}
	if state.Source != id || state.Through.IsZero() || time.Since(state.Through) > time.Minute {
		return errors.New("archive has not confirmed a source sample within 60 seconds")
	}
	return nil
}
