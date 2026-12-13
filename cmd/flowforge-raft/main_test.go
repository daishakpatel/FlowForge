package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/devcerts"
	"github.com/daishakpatel/flowforge/internal/raftkv/client"
	"github.com/daishakpatel/flowforge/internal/testutil"
)

func TestMain(m *testing.M) { testutil.LeakCheck(m) }

// proc is one flowforge-raft process run in-process. Its listeners are created up front, so the
// addresses are known before any node starts and no port can be taken in between.
type proc struct {
	id     uint64
	env    map[string]string
	lis    map[string]net.Listener
	cancel context.CancelFunc
	done   chan error
}

func (p *proc) listen(_ context.Context, _, addr string) (net.Listener, error) {
	if l, ok := p.lis[addr]; ok {
		return l, nil
	}
	return nil, fmt.Errorf("unexpected listen on %s", addr)
}

func loopback(t *testing.T) net.Listener {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// startCluster runs three processes and stops them in t.Cleanup.
func startCluster(t *testing.T) []*proc { t.Helper(); return startClusterEnv(t, nil) }

// startClusterEnv is startCluster with extra environment for every node.
func startClusterEnv(t *testing.T, extra map[string]string) []*proc {
	t.Helper()
	procs := make([]*proc, 3)
	var peers []string
	for i := range procs {
		p := &proc{id: uint64(i + 1), lis: map[string]net.Listener{}, done: make(chan error, 1)}
		p.env = map[string]string{"FF_RAFT_NODE_ID": strconv.Itoa(i + 1), "FF_RAFT_DATA_DIR": t.TempDir(), "FF_LOG_LEVEL": "error",
			"FF_RAFT_ADMIN_TOKEN": testAdminToken}
		for _, key := range []string{"FF_RAFT_CLIENT_ADDR", "FF_RAFT_PEER_ADDR", "FF_RAFT_HTTP_ADDR"} {
			l := loopback(t)
			p.lis[l.Addr().String()] = l
			p.env[key] = l.Addr().String()
		}
		peers = append(peers, fmt.Sprintf("%d=%s", p.id, p.env["FF_RAFT_PEER_ADDR"]))
		procs[i] = p
	}
	for _, p := range procs {
		p.env["FF_RAFT_PEERS"] = strings.Join(peers, ",")
		maps.Copy(p.env, extra)
		opts := config.Options{LookupEnv: func(k string) (string, bool) { v, ok := p.env[k]; return v, ok }}
		ctx, cancel := context.WithCancel(context.Background())
		p.cancel = cancel
		go func() { p.done <- run(ctx, opts, io.Discard, p.listen) }()
	}
	t.Cleanup(func() {
		for _, p := range procs {
			p.cancel()
			if err := <-p.done; err != nil {
				t.Errorf("node %d: run returned %v", p.id, err)
			}
		}
	})
	return procs
}

// TestRun_ServesAClusterAndHandsOffLeadershipOnShutdown runs three flowforge-raft processes,
// writes through the client, then shuts the leader down gracefully while a writer keeps going:
// leadership moves before the node stops, every write succeeds, and the writer is redirected at
// most once.
func TestRun_ServesAClusterAndHandsOffLeadershipOnShutdown(t *testing.T) {
	procs := startCluster(t)
	var redirects atomic.Int64
	countRedirects := grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoker(ctx, method, req, reply, cc, opts...)
		for _, d := range status.Convert(err).Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == "NOT_LEADER" {
				redirects.Add(1)
			}
		}
		return err
	})
	var eps []string
	for _, p := range procs {
		eps = append(eps, p.env["FF_RAFT_CLIENT_ADDR"])
	}
	cl, err := client.New(client.Config{
		Endpoints:   eps,
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), countRedirects},
		Rand:        rand.New(rand.NewPCG(1, 1)), //nolint:gosec // G404: seeded jitter keeps the test reproducible
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var lead uint64
	testutil.WaitFor(t, func() bool {
		st, err := cl.Status(ctx)
		lead = st.GetLeaderId()
		return err == nil && lead != 0
	}, 20*time.Second)
	if _, err := cl.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := cl.Get(ctx, "k"); err != nil || string(got.GetKv().GetValue()) != "v" {
		t.Fatalf("Get = %v, %v", got, err)
	}

	// The client now writes to the leader. Keep writing while the leader shuts down.
	redirects.Store(0)
	stop := make(chan struct{})
	var writes atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := cl.Put(ctx, "w", []byte(strconv.Itoa(i))); err != nil {
				t.Errorf("write %d during the handoff: %v", i, err)
				return
			}
			writes.Add(1)
		}
	})
	old := procs[lead-1]
	old.cancel()
	if err := <-old.done; err != nil {
		t.Fatalf("the leader's run returned %v", err)
	}
	old.done <- nil // for the cleanup
	before := writes.Load()
	testutil.WaitFor(t, func() bool { return writes.Load() > before+20 }, 20*time.Second)
	close(stop)
	wg.Wait()

	st, err := cl.Status(ctx)
	if err != nil || st.GetLeaderId() == 0 || st.GetLeaderId() == lead {
		t.Fatalf("after the shutdown: Status = %v, %v (old leader %d)", st, err, lead)
	}
	if n := redirects.Load(); n > 1 {
		t.Fatalf("the writer was redirected %d times, want at most 1", n)
	}
	t.Logf("leader %d handed off to %d; %d writes, %d redirect(s)", lead, st.GetLeaderId(), writes.Load(), redirects.Load())
}

const testAdminToken = "dev-only-admin-token"

// leaderState matches the status JSON of a leader; protojson varies its whitespace on purpose.
var leaderState = regexp.MustCompile(`"state":\s*"LEADER"`)

// admin runs a subcommand as the CLI would, with token as FF_RAFT_ADMIN_TOKEN, and returns its
// exit code and output.
func admin(token string, args ...string) (int, string) {
	var out, errOut strings.Builder
	opts := config.Options{LookupEnv: func(k string) (string, bool) {
		if k == "FF_RAFT_ADMIN_TOKEN" && token != "" {
			return token, true
		}
		return "", false
	}}
	code := runAdmin(context.Background(), args, opts, &out, &errOut)
	return code, out.String() + errOut.String()
}

// TestAdminAndMetrics_AgainstACluster runs three processes and exercises every admin subcommand
// and the metrics catalogue (04.06).
func TestAdminAndMetrics_AgainstACluster(t *testing.T) {
	procs := startCluster(t)
	addrs := make([]string, len(procs))
	for i, p := range procs {
		addrs[i] = p.env["FF_RAFT_CLIENT_ADDR"]
	}
	var lead int
	testutil.WaitFor(t, func() bool {
		for i, a := range addrs {
			if code, out := admin("", "status", "--addr", a); code == 0 && leaderState.MatchString(out) {
				lead = i
				return true
			}
		}
		return false
	}, 20*time.Second)
	if code, out := admin("", "health", "--addr", addrs[lead]); code != 0 || !strings.Contains(out, "READY") {
		t.Fatalf("health = %d %q", code, out)
	}
	// Equal state hashes at equal applied indexes on every node.
	testutil.WaitFor(t, func() bool {
		code, out := admin("", "dump-state-hash", "--addr", strings.Join(addrs, ","))
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if code != 0 || len(lines) != 3 {
			return false
		}
		for _, l := range lines {
			if l[strings.Index(l, "applied="):] != lines[0][strings.Index(lines[0], "applied="):] {
				return false
			}
		}
		return true
	}, 10*time.Second)
	for _, cmd := range []string{"snapshot-now", "compact"} {
		if code, out := admin(testAdminToken, cmd, "--addr", addrs[lead]); code != 0 {
			t.Fatalf("%s = %d %q", cmd, code, out)
		}
	}
	if code, _ := admin("", "snapshot-now", "--addr", addrs[lead]); code != 1 {
		t.Fatalf("snapshot-now without a token exited %d", code)
	}
	if code, _ := admin("wrong", "compact", "--addr", addrs[lead]); code != 1 {
		t.Fatalf("compact with a wrong token exited %d", code)
	}
	if code, _ := admin("", "nonsense"); code != 2 {
		t.Fatalf("unknown subcommand exited %d", code)
	}
	to := (lead+1)%3 + 1 // a node id other than the leader's
	if code, out := admin(testAdminToken, "transfer-leader", "--addr", addrs[lead], "--to", strconv.Itoa(to)); code != 0 {
		t.Fatalf("transfer-leader = %d %q", code, out)
	}
	testutil.WaitFor(t, func() bool {
		code, out := admin("", "status", "--addr", addrs[to-1])
		return code == 0 && leaderState.MatchString(out)
	}, 10*time.Second)

	// Every Raft metric of 00E §11 (and §11.1) is exported.
	res, err := http.Get("http://" + procs[lead].env["FF_RAFT_HTTP_ADDR"] + "/metrics") //nolint:noctx // test-only one-shot GET
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	for _, name := range []string{
		"flowforge_raft_is_leader", "flowforge_raft_term", "flowforge_raft_commit_index", "flowforge_raft_applied_index",
		"flowforge_raft_proposals_pending", "flowforge_raft_peer_unreachable", "flowforge_raft_snapshot_total",
		"flowforge_raft_apply_duration_seconds", "flowforge_raft_write_duration_seconds", "flowforge_raft_leader_changes_total",
	} {
		if !bytes.Contains(body, []byte("\n"+name)) {
			t.Errorf("/metrics lacks %s", name)
		}
	}
}

// TestRun_MutualTLS (09.01 §8): with FF_TLS_* and FF_TLS_CLIENT_AUTH=require the peers elect a
// leader over mTLS and a client with a certificate from the CA reads and writes, while a client
// with no certificate, an expired one, another CA's, or plaintext is refused.
func TestRun_MutualTLS(t *testing.T) {
	dir := t.TempDir()
	now := clock.Real{}.Now()
	ca, err := devcerts.NewCA("raft test CA", now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	other, err := devcerts.NewCA("other CA", now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, ca.CertPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	issue := func(a *devcerts.CA, name string, from, to time.Time) config.TLS {
		t.Helper()
		cert, key, err := a.IssueFiles(dir, name, []string{"127.0.0.1", "localhost"}, from, to)
		if err != nil {
			t.Fatal(err)
		}
		return config.TLS{Cert: cert, Key: key, CA: caFile, ClientAuth: "require"}
	}
	node := issue(ca, "node", now.Add(-time.Hour), now.Add(time.Hour))
	procs := startClusterEnv(t, map[string]string{"FF_TLS_CERT": node.Cert, "FF_TLS_KEY": node.Key, "FF_TLS_CA": caFile, "FF_TLS_CLIENT_AUTH": "require"})
	var eps []string
	for _, p := range procs {
		eps = append(eps, p.env["FF_RAFT_CLIENT_ADDR"])
	}
	dial := func(s config.TLS) *client.Client {
		t.Helper()
		tc, err := s.ClientConfig()
		if err != nil {
			t.Fatal(err)
		}
		cl, err := client.New(client.Config{Endpoints: eps, TLS: tc, MaxAttempts: 2, BaseBackoff: 50 * time.Millisecond, MaxBackoff: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cl.Close() })
		return cl
	}
	good := dial(issue(ca, "client", now.Add(-time.Hour), now.Add(time.Hour)))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	testutil.WaitFor(t, func() bool { st, err := good.Status(ctx); return err == nil && st.GetLeaderId() != 0 }, 20*time.Second)
	if _, err := good.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put over mTLS: %v", err)
	}

	noCert := node
	noCert.Cert, noCert.Key = "", ""
	stranger := issue(other, "stranger", now.Add(-time.Hour), now.Add(time.Hour)) // trusts the cluster's CA, signed by another
	for name, cl := range map[string]*client.Client{
		"no certificate": dial(noCert),
		"expired":        dial(issue(ca, "expired", now.Add(-2*time.Hour), now.Add(-time.Hour))),
		"another CA":     dial(stranger),
		"plaintext":      dial(config.TLS{}),
	} {
		cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
		if _, err := cl.Get(cctx, "k"); err == nil {
			t.Errorf("%s: read accepted", name)
		}
		ccancel()
	}
}

func TestRun_RejectsBadConfig(t *testing.T) {
	err := run(context.Background(), config.Options{LookupEnv: func(string) (string, bool) { return "", false }}, io.Discard,
		func(context.Context, string, string) (net.Listener, error) { return nil, errors.New("unused") })
	if err == nil {
		t.Fatal("run with no configuration succeeded")
	}
}

func TestClusterID_DependsOnVotersOnly(t *testing.T) {
	a := clusterID([]uint64{1, 2, 3})
	if a == 0 || a != clusterID([]uint64{3, 1, 2}) || a == clusterID([]uint64{1, 2, 4}) {
		t.Fatalf("clusterID not a stable function of the voter set: %x", a)
	}
}
