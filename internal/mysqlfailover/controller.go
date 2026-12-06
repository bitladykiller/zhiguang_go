package mysqlfailover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

const managedLabel = "com.zhiguang.mysql-failover"

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]*$`)
var passwordPattern = regexp.MustCompile(`^[a-f0-9]{32,64}$`)

type identity struct{ Name, Container, UUID string }

type topology struct {
	Primary identity
	Pending identity
	Fenced  bool
}

type controller struct {
	names                 []string
	project               string
	password, replication string
	path                  string
	state                 topology
	engine                dockerEngine
	proxy                 *proxy
	failures              int
}

// Run owns the local failover journal and the stable MySQL TCP endpoint.
func Run(ctx context.Context) error {
	c := controller{
		names: strings.Split(os.Getenv("MYSQL_FAILOVER_NODES"), ","), password: os.Getenv("MYSQL_ROOT_PASSWORD"),
		project:     os.Getenv("MYSQL_FAILOVER_PROJECT"),
		replication: os.Getenv("MYSQL_FAILOVER_REPLICATION_PASSWORD"), path: "/state/topology.json",
		engine: localDocker(), proxy: &proxy{clients: make(map[net.Conn]struct{})},
	}
	if len(c.names) != 3 || c.project == "" || c.password == "" || !passwordPattern.MatchString(c.replication) {
		return errors.New("three MySQL nodes, root credentials and a 32–64 character hex replication password are required")
	}
	lock, err := os.OpenFile(filepath.Join(filepath.Dir(c.path), "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if lockErr := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); lockErr != nil {
		return fmt.Errorf("lock failover state: %w", lockErr)
	}
	if err = c.load(); err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", ":3306")
	if err != nil {
		return err
	}
	defer listener.Close()
	go c.proxy.serve(ctx, listener)
	c.monitor(ctx)
	return nil
}

func (c *controller) load() error {
	seen := make(map[string]bool, len(c.names))
	for _, name := range c.names {
		if !namePattern.MatchString(name) || seen[name] {
			return errors.New("invalid or duplicate MySQL node name")
		}
		seen[name] = true
	}
	raw, err := os.ReadFile(c.path)
	switch {
	case err == nil:
		if decodeErr := json.Unmarshal(raw, &c.state); decodeErr != nil {
			return decodeErr
		}
		if !seen[c.state.Primary.Name] || (c.state.Pending.Name != "" && !seen[c.state.Pending.Name]) {
			return errors.New("failover state does not match configured nodes")
		}
	case errors.Is(err, os.ErrNotExist):
	default:
		return err
	}
	return nil
}

func (c *controller) save(state topology) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	dir := filepath.Dir(c.path)
	file, err := os.CreateTemp(dir, ".topology-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = file.Chmod(0644); err != nil {
		file.Close()
		return err
	}
	_, writeErr := file.Write(data)
	if err = errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), c.path); err != nil {
		return err
	}
	folder, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer folder.Close()
	if err := folder.Sync(); err != nil {
		return err
	}
	c.state = state
	return nil
}

func (c *controller) monitor(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		attempt, cancel := context.WithTimeout(ctx, 25*time.Second)
		err := c.step(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("mysql failover: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *controller) step(ctx context.Context) error {
	switch {
	case c.state.Primary.Name == "":
		return c.bootstrap(ctx)
	case c.state.Pending.Name != "":
		return c.promote(ctx)
	case c.state.Fenced:
		return c.elect(ctx)
	}
	current := c.state.Primary
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	n, done, err := c.open(probe, current.Name)
	if err == nil {
		err = c.servePrimary(probe, n, current)
		done()
		cancel()
		if err != nil {
			c.proxy.route("")
		} else {
			c.failures = 0
		}
		return err
	}
	cancel()
	c.proxy.route("")
	c.failures++
	if c.failures < 3 {
		return fmt.Errorf("primary probe %d: %w", c.failures, err)
	}
	return c.elect(ctx)
}

func (c *controller) servePrimary(ctx context.Context, n *mysqlNode, id identity) error {
	if n.uuid != id.UUID || n.hasChannel {
		return errors.New("primary identity or replication state changed")
	}
	if n.readOnly {
		info, err := c.inspectNode(ctx, id.Name)
		if err != nil {
			return err
		}
		if info.ID != id.Container || !info.State.Running {
			return errors.New("primary container identity changed")
		}
		if err := n.exec(ctx, "SET GLOBAL read_only=OFF"); err != nil {
			return err
		}
	}
	c.proxy.route(id.Name + ":3306")
	return nil
}

func (c *controller) inspectNode(ctx context.Context, name string) (containerInfo, error) {
	info, err := c.engine.service(ctx, c.project, name)
	if err == nil && (info.ID == "" || info.Config.Labels[managedLabel] != "true") {
		err = fmt.Errorf("%s is outside the managed MySQL topology", name)
	}
	return info, err
}

func (c *controller) bootstrap(ctx context.Context) error {
	n, done, err := c.open(ctx, c.names[0])
	if err != nil {
		return err
	}
	defer done()
	if n.hasChannel || !n.readOnly {
		return errors.New("initial primary must be read-only with no replication channel")
	}
	for _, name := range c.names[1:] {
		peer, closePeer, openErr := c.open(ctx, name)
		if openErr != nil {
			return openErr
		}
		ready := peer.isReplicaOf(n.uuid) && peer.replicating
		closePeer()
		if !ready {
			return fmt.Errorf("waiting for initial replica %s", name)
		}
	}
	info, err := c.inspectNode(ctx, n.name)
	if err != nil {
		return err
	}
	return c.save(topology{Primary: identity{n.name, info.ID, n.uuid}})
}

func (c *controller) fence(ctx context.Context, id identity) error {
	info, err := c.inspectNode(ctx, id.Name)
	if err != nil {
		return err
	}
	if info.ID != id.Container {
		return errors.New("cannot fence a different container under the old primary name")
	}
	return c.engine.fence(ctx, id.Container)
}

func (c *controller) replicas(ctx context.Context, former identity) ([]*mysqlNode, func(), error) {
	nodes := make([]*mysqlNode, 0, len(c.names)-1)
	cleanup := make([]func(), 0, cap(nodes))
	closeAll := func() {
		for _, closeNode := range cleanup {
			closeNode()
		}
	}
	for _, name := range c.names {
		if name == former.Name {
			continue
		}
		node, done, err := c.open(ctx, name)
		if err != nil {
			closeAll()
			return nil, func() {}, fmt.Errorf("inspect possible replica %s: %w", name, err)
		}
		cleanup = append(cleanup, done)
		if !node.isReplicaOf(former.UUID) {
			closeAll()
			return nil, func() {}, fmt.Errorf("%s is not an eligible replica of %s", name, former.Name)
		}
		nodes = append(nodes, node)
	}
	return nodes, closeAll, nil
}

func (c *controller) elect(ctx context.Context) error {
	former := c.state.Primary
	nodes, done, err := c.replicas(ctx, former)
	if err != nil {
		return err
	}
	defer done()
	if err = c.fence(ctx, former); err != nil {
		return err
	}
	if !c.state.Fenced {
		if err = c.save(topology{Primary: former, Fenced: true}); err != nil {
			return err
		}
	}
	for _, n := range nodes {
		if err = n.lockBackup(ctx); err != nil {
			return fmt.Errorf("reserve replica %s: %w", n.name, err)
		}
	}
	for _, n := range nodes {
		if err = n.drain(ctx); err != nil {
			return fmt.Errorf("drain %s: %w", n.name, err)
		}
	}
	winner, err := bestReplica(ctx, nodes)
	if err != nil {
		return err
	}
	info, err := c.inspectNode(ctx, winner.name)
	if err != nil {
		return err
	}
	pending := identity{winner.name, info.ID, winner.uuid}
	log.Printf("fenced %s, selected %s for promotion", former.Name, winner.name)
	return c.save(topology{Primary: former, Pending: pending, Fenced: true})
}

func (c *controller) promote(ctx context.Context) error {
	former, pending := c.state.Primary, c.state.Pending
	if err := c.fence(ctx, former); err != nil {
		return err
	}
	n, done, err := c.open(ctx, pending.Name)
	if err != nil {
		return err
	}
	defer done()
	info, err := c.inspectNode(ctx, n.name)
	if err != nil {
		return err
	}
	if info.ID != pending.Container || n.uuid != pending.UUID || !n.readOnly ||
		(n.hasChannel && !n.isReplicaOf(former.UUID)) {
		return errors.New("pending primary identity or replication state changed")
	}
	if err := n.detach(ctx); err != nil {
		return err
	}
	for _, name := range c.names {
		if name == former.Name || name == pending.Name {
			continue
		}
		if err := c.reparent(ctx, name, n); err != nil {
			return fmt.Errorf("reparent %s: %w", name, err)
		}
	}
	if err := c.save(topology{Primary: pending}); err != nil {
		return err
	}
	c.failures = 0
	log.Printf("promoted %s", n.name)
	return nil
}

func (c *controller) reparent(ctx context.Context, name string, primary *mysqlNode) error {
	peer, done, err := c.open(ctx, name)
	if err != nil {
		return err
	}
	defer done()
	if !peer.readOnly || !peer.hasChannel || !peer.autoPosition || !peer.healthy {
		return errors.New("peer has unexpected replication state")
	}
	if err = peer.lockBackup(ctx); err != nil {
		return err
	}
	subset, err := primary.contains(ctx, peer.executed)
	if err != nil || !subset {
		return errors.Join(err, errors.New("peer history diverged"))
	}
	if peer.isReplicaOf(primary.uuid) && peer.replicating {
		return nil
	}
	if err := c.follow(ctx, peer, primary); err != nil {
		return err
	}
	if err := peer.exec(ctx, "START REPLICA"); err != nil {
		return err
	}
	return peer.waitForSource(ctx, primary.uuid)
}

func (n *mysqlNode) waitForSource(ctx context.Context, source string) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := n.readChannel(ctx); err != nil {
			return err
		}
		if n.isReplicaOf(source) && n.replicating {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
