package mysqlbackup

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

func restore(ctx context.Context, repo repository, target server, key string, stop position) error {
	if !logFileName.MatchString(stop.File) || stop.Pos < 4 {
		return errors.New("invalid stop position")
	}
	var saved manifest
	if _, err := repo.readJSON(ctx, key, &saved); err != nil {
		return err
	}
	if _, err := uuid.Parse(saved.Source); err != nil || !logFileName.MatchString(saved.Start.File) || saved.Start.Pos < 4 {
		return errors.New("invalid snapshot manifest")
	}
	if saved.Scope != "" && saved.Scope != instanceScope {
		return fmt.Errorf("unsupported backup scope %q", saved.Scope)
	}
	var state checkpoint
	if _, err := repo.readJSON(ctx, checkpointKey, &state); err != nil {
		return err
	}
	if state.Source != saved.Source || !atOrBefore(saved.Start, stop) || !atOrBefore(stop, position{state.Next, 4}) ||
		stop.File == state.Next {
		return errors.New("stop file is outside the confirmed archive range")
	}
	conn, done, err := target.connect(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err := lock(ctx, conn, "zhiguang-restore"); err != nil {
		return err
	}
	var targetID, gtidMode string
	var writable bool
	var schemas, channels int
	err = conn.QueryRowContext(ctx, `SELECT @@server_uuid, @@gtid_mode, NOT @@read_only,
		(SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name NOT IN ('mysql','sys','performance_schema','information_schema')),
		(SELECT COUNT(*) FROM performance_schema.replication_connection_configuration)`).Scan(&targetID, &gtidMode, &writable, &schemas, &channels)
	if err != nil {
		return err
	}
	if targetID == saved.Source || schemas != 0 || channels != 0 {
		return errors.New("restore requires a fresh isolated instance with no application schemas or replication")
	}
	if !writable || gtidMode != "OFF" {
		return errors.New("restore target must be writable and use GTID OFF")
	}
	dir, err := os.MkdirTemp("", "mysql-restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	dump := filepath.Join(dir, "full.sql.gz")
	if err := repo.download(ctx, saved.Dump, dump); err != nil {
		return err
	}
	roll := filepath.Join(dir, "replay.sql")
	if err := prepareReplay(ctx, repo, dir, roll, saved, stop); err != nil {
		return err
	}
	if saved.Scope == instanceScope {
		if _, schedulerErr := conn.ExecContext(ctx, "SET GLOBAL event_scheduler = OFF"); schedulerErr != nil {
			return fmt.Errorf("disable events on restore target: %w", schedulerErr)
		}
	}
	f, err := os.Open(dump)
	if err != nil {
		return err
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer z.Close()
	replay, err := os.Open(roll)
	if err != nil {
		return err
	}
	defer replay.Close()
	cmd := target.command(ctx, "mysql", "--binary-mode", "--init-command=SET SESSION sql_log_bin=0")
	cmd.Stdin = io.MultiReader(z, replay)
	if saved.Scope == instanceScope {
		cmd.Stdin = io.MultiReader(cmd.Stdin, strings.NewReader("\nFLUSH PRIVILEGES;\n"))
	}
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("restore failed; discard the partial restore instance: %w", err)
	}
	fmt.Printf("restored %s up to %s:%d (exclusive)\n", key, stop.File, stop.Pos)
	return nil
}

func atOrBefore(a, b position) bool {
	aa, bb := logFileName.FindStringSubmatch(a.File), logFileName.FindStringSubmatch(b.File)
	if aa == nil || bb == nil || aa[1] != bb[1] {
		return false
	}
	an, e1 := strconv.ParseUint(aa[2], 10, 32)
	bn, e2 := strconv.ParseUint(bb[2], 10, 32)
	return e1 == nil && e2 == nil && (an < bn || an == bn && a.Pos <= b.Pos)
}

func prepareReplay(ctx context.Context, repo repository, dir, output string, saved manifest, stop position) (result error) {
	sqlFile, err := os.Create(output)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, sqlFile.Close()) }()
	for name := saved.Start.File; ; {
		var entry archivedLog
		if _, err := repo.readJSON(ctx, logKey(saved.Source, name)+".json", &entry); err != nil {
			return fmt.Errorf("read binlog %s manifest: %w", name, err)
		}
		if entry.Source != saved.Source || entry.File != name || !adjacent(name, entry.Next) {
			return fmt.Errorf("invalid binlog chain at %s", name)
		}
		file := filepath.Join(dir, name)
		if err := repo.download(ctx, entry.Object, file); err != nil {
			return err
		}
		args := []string{"--verify-binlog-checksum", "--skip-gtids"}
		if saved.Scope == "" {
			args = append(args, "--database="+legacySchema)
		}
		for _, p := range []struct {
			position
			flag string
		}{{saved.Start, "--start-position="}, {stop, "--stop-position="}} {
			if p.File == name {
				if err := transactionBoundary(file, p.Pos); err != nil {
					return fmt.Errorf("%s:%d: %w", name, p.Pos, err)
				}
				args = append(args, p.flag+strconv.FormatInt(p.Pos, 10))
			}
		}
		cmd := exec.CommandContext(ctx, "mysqlbinlog", append(args, file)...)
		cmd.Stdout, cmd.Stderr = sqlFile, os.Stderr
		if err := cmd.Run(); err != nil {
			return err
		}
		if err := os.Remove(file); err != nil {
			return err
		}
		if name == stop.File {
			return nil
		}
		name = entry.Next
	}
}

// MySQL 8 ROW logs begin each transaction with a GTID or anonymous GTID event.
func transactionBoundary(file string, want int64) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	var magic [4]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil || magic != [4]byte{0xfe, 'b', 'i', 'n'} {
		return errors.New("invalid binlog header")
	}
	for at := int64(4); at <= want && at < info.Size(); {
		var h [19]byte
		if _, err := f.ReadAt(h[:], at); err != nil {
			return err
		}
		length := int64(binary.LittleEndian.Uint32(h[9:13]))
		if length < int64(len(h)) || at+length > info.Size() {
			return errors.New("invalid binlog event length")
		}
		if at == want && (at == 4 || h[4] == 33 || h[4] == 34 || h[4] == 4 || h[4] == 3) {
			return nil
		}
		at += length
	}
	return errors.New("position is not a transaction boundary")
}
