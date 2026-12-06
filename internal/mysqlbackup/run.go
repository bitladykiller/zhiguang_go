package mysqlbackup

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type server struct{ address, user, password, expectedUUID string }

func mysqlServer(address, role string) server {
	user := os.Getenv("BACKUP_" + role + "_USER")
	if user == "" {
		user = "root"
	}
	return server{address: address, user: user, password: os.Getenv("BACKUP_" + role + "_PASSWORD")}
}

var serviceName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]*$`)

func activeBackup(repo repository, source server) (repository, server, error) {
	path := os.Getenv("BACKUP_TOPOLOGY_FILE")
	if path == "" {
		return repo, source, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return repo, source, err
	}
	var topology struct {
		Primary, Pending struct{ Name, UUID string }
		Fenced           bool
	}
	if decodeErr := json.Unmarshal(raw, &topology); decodeErr != nil {
		return repo, source, decodeErr
	}
	if topology.Fenced || topology.Pending.Name != "" {
		return repo, source, errors.New("waiting for MySQL promotion to complete")
	}
	id, err := uuid.Parse(topology.Primary.UUID)
	if err != nil || !serviceName.MatchString(topology.Primary.Name) {
		return repo, source, errors.New("invalid MySQL backup topology")
	}
	source.address = net.JoinHostPort(topology.Primary.Name, "3306")
	source.expectedUUID = id.String()
	repo.prefix += "/sources/" + id.String()
	return repo, source, nil
}

func (s server) connect(ctx context.Context) (*sql.Conn, func(), error) {
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd = "tcp", s.address, s.user, s.password
	cfg.TLSConfig, cfg.Timeout, cfg.ReadTimeout = "skip-verify", 4*time.Second, 15*time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return conn, func() { conn.Close(); db.Close() }, nil
}

func (s server) command(ctx context.Context, name string, options ...string) *exec.Cmd {
	host, port, _ := net.SplitHostPort(s.address)
	args := []string{"--no-defaults", "--host=" + host, "--port=" + port,
		"--user=" + s.user, "--ssl-mode=REQUIRED"}
	cmd := exec.CommandContext(ctx, name, append(args, options...)...)
	cmd.Env = append(os.Environ(), "MYSQL_PWD="+s.password)
	cmd.Stderr = os.Stderr
	return cmd
}

func lock(ctx context.Context, conn *sql.Conn, name string) error {
	var granted sql.NullInt64
	err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", name).Scan(&granted)
	if err == nil && granted.Int64 != 1 {
		return errBusy
	}
	return err
}

var errBusy = errors.New("backup operation already running")

// Run dispatches an operation with the backup environment configuration.
func Run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("expected schedule, full, archive, archive-once, status, or restore")
	}
	endpoint, err := url.Parse(os.Getenv("BACKUP_S3_ENDPOINT"))
	if err != nil || endpoint == nil || endpoint.Hostname() == "" ||
		(endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
		(endpoint.Path != "" && endpoint.Path != "/") || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return errors.New("BACKUP_S3_ENDPOINT must be an HTTP(S) origin")
	}
	bucket, prefix := os.Getenv("BACKUP_S3_BUCKET"), strings.Trim(os.Getenv("BACKUP_PREFIX"), "/")
	access, secret := os.Getenv("BACKUP_S3_ACCESS_KEY"), os.Getenv("BACKUP_S3_SECRET_KEY")
	if bucket == "" || prefix == "" || access == "" || secret == "" {
		return errors.New("S3 bucket, prefix and credentials are required")
	}
	client, err := minio.New(endpoint.Host, &minio.Options{Secure: endpoint.Scheme == "https",
		BucketLookup: minio.BucketLookupPath, Region: "us-east-1", MaxRetries: 3, Creds: credentials.NewStaticV4(access, secret, "")})
	if err != nil {
		return err
	}
	repo := repository{client, bucket, prefix}
	source := mysqlServer(os.Getenv("BACKUP_SOURCE"), "SOURCE")
	mode := args[0]
	host := source.address
	if mode == "restore" {
		host = os.Getenv("BACKUP_RESTORE_TARGET")
	}
	if _, _, err := net.SplitHostPort(host); err != nil {
		return errors.New("MySQL address must be host:port")
	}
	work := func(fn func(context.Context) error, timeout time.Duration) error {
		jobCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return fn(jobCtx)
	}
	active := func(fn func(context.Context, repository, server) error) func(context.Context) error {
		return func(c context.Context) error {
			currentRepo, currentSource, topologyErr := activeBackup(repo, source)
			if topologyErr != nil {
				return topologyErr
			}
			return fn(c, currentRepo, currentSource)
		}
	}
	full := active(fullBackup)
	archive := active(archiveOnce)
	switch mode {
	case "full":
		return work(full, 2*time.Hour)
	case "archive-once":
		return work(archive, 4*time.Minute)
	case "status":
		return work(active(status), 10*time.Second)
	case "archive":
		interval := 20 * time.Second
		if raw := os.Getenv("BACKUP_ARCHIVE_INTERVAL"); raw != "" {
			interval, err = time.ParseDuration(raw)
			if err != nil || interval < time.Second || interval > 30*time.Second {
				return errors.New("archive interval must be 1s to 30s")
			}
		}
		return repeat(ctx, interval, func() error { return work(archive, 4*time.Minute) })
	case "schedule":
		tz, err := time.LoadLocation("Asia/Shanghai")
		if err != nil {
			return err
		}
		go repeat(ctx, 10*time.Second, func() error {
			return work(active(func(c context.Context, r repository, s server) error {
				return reconcileReplicas(c, r, s.address)
			}), 8*time.Second)
		})
		return repeat(ctx, time.Minute, func() error {
			now := time.Now().In(tz)
			if now.Hour() < 3 {
				now = now.AddDate(0, 0, -1)
			}
			return work(active(func(c context.Context, repo repository, source server) error {
				var saved manifest
				_, err := repo.readJSON(c, dailyKey(now.Format(time.DateOnly)), &saved)
				if errors.Is(err, os.ErrNotExist) {
					return fullForDay(c, repo, source, now.Format(time.DateOnly))
				}
				if err == nil && saved.Scope != instanceScope {
					return errors.New("daily manifest is not an instance backup; configure a new BACKUP_PREFIX")
				}
				return err
			}), 2*time.Hour)
		})
	case "restore":
		if len(args) != 4 {
			return errors.New("restore requires manifest, stop binlog file and stop position")
		}
		pos, err := strconv.ParseInt(args[3], 10, 64)
		if err != nil {
			return err
		}
		target := mysqlServer(host, "RESTORE")
		return work(func(c context.Context) error {
			return restore(c, repo, target, args[1], position{args[2], pos})
		}, 3*time.Hour)
	default:
		return fmt.Errorf("unknown operation %q", mode)
	}
}

func repeat(ctx context.Context, every time.Duration, fn func() error) error {
	for ctx.Err() == nil {
		if err := fn(); err != nil && !errors.Is(err, errBusy) {
			log.Printf("backup job failed: %v", err)
		}
		timer := time.NewTimer(every)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}
