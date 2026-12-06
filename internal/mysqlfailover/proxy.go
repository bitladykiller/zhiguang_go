package mysqlfailover

import (
	"context"
	"io"
	"net"
	"sync"
	"time"
)

type proxy struct {
	mu      sync.Mutex
	target  string
	clients map[net.Conn]struct{}
}

func (p *proxy) route(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if target == p.target {
		return
	}
	p.target = target
	for conn := range p.clients {
		conn.Close()
	}
}

func (p *proxy) serve(ctx context.Context, listener net.Listener) {
	defer p.route("")
	defer context.AfterFunc(ctx, func() { listener.Close() })()
	for {
		client, err := listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		target := p.target
		if target == "" {
			p.mu.Unlock()
			client.Close()
			continue
		}
		p.clients[client] = struct{}{}
		p.mu.Unlock()
		go p.forward(ctx, client, target)
	}
}

func (p *proxy) forward(ctx context.Context, client net.Conn, target string) {
	defer func() {
		client.Close()
		p.mu.Lock()
		delete(p.clients, client)
		p.mu.Unlock()
	}()
	dial := net.Dialer{Timeout: 2 * time.Second}
	upstream, err := dial.DialContext(ctx, "tcp", target)
	if err != nil {
		return
	}
	defer upstream.Close()
	go func() {
		defer upstream.Close()
		_, _ = io.Copy(upstream, client)
	}()
	_, _ = io.Copy(client, upstream)
}
