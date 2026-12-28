package testutil

import (
	"context"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
)

// Proxy forwards TCP connections to a target, and a test can Cut it to make the target look
// down: open connections drop and new ones are refused until Restore. It simulates a database
// outage without stopping a container other tests share (task 03.04). SetLatency delays every
// chunk it forwards, simulating a slow database (task 05.06).
type Proxy struct {
	ln     net.Listener
	target string

	stop context.Context // cancelled at cleanup: ends injected delays

	mu      sync.Mutex
	down    bool
	latency time.Duration
	conns   map[net.Conn]struct{}
	wg      sync.WaitGroup
}

// SetLatency delays each chunk forwarded in either direction by d from now on (0 removes it).
func (p *Proxy) SetLatency(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latency = d
}

// NewProxy starts a Proxy to target (host:port) on a loopback port; it stops in t.Cleanup.
func NewProxy(t testing.TB, target string) *Proxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop, cancel := context.WithCancel(context.Background())
	p := &Proxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}, stop: stop}
	p.wg.Add(1)
	go p.accept()
	t.Cleanup(func() {
		cancel()
		_ = ln.Close() // ends accept
		p.Cut()
		p.wg.Wait()
	})
	return p
}

// ProxyDSN returns dsn with its host:port replaced by the proxy's, and starts that proxy.
func ProxyDSN(t testing.TB, dsn string) (*Proxy, string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DSN: %v", err) // the DSN is a test container's, without secrets
	}
	p := NewProxy(t, u.Host)
	u.Host = p.ln.Addr().String()
	return p, u.String()
}

// Addr is the proxy's listening address (host:port), to give a client in place of the target's.
func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// Cut drops every open connection and refuses new ones until Restore.
func (p *Proxy) Cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for c := range p.conns {
		_ = c.Close() // the peer sees the connection drop, which is the point
	}
	clear(p.conns)
}

// Restore accepts connections again.
func (p *Proxy) Restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
}

func (p *Proxy) accept() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return // listener closed
		}
		p.mu.Lock()
		down := p.down
		p.mu.Unlock()
		if down {
			_ = c.Close() // refused while cut
			continue
		}
		up, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		if !p.track(c, up) {
			continue
		}
		p.wg.Add(2)
		go p.pipe(c, up)
		go p.pipe(up, c)
	}
}

// track registers both ends unless the proxy was cut meanwhile, in which case it closes them.
func (p *Proxy) track(a, b net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		_, _ = a.Close(), b.Close()
		return false
	}
	p.conns[a], p.conns[b] = struct{}{}, struct{}{}
	return true
}

func (p *Proxy) pipe(dst, src net.Conn) {
	defer p.wg.Done()
	defer func() { _, _ = dst.Close(), src.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.mu.Lock()
			d := p.latency
			p.mu.Unlock()
			if d > 0 {
				_ = clock.Real{}.Sleep(p.stop, d) // the injected delay; cleanup ends it
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return // either side closed
		}
	}
}
