package config

import (
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/devcerts"
)

// pki writes a CA with certificates for "server" and "client" (valid now) and "expired", plus a
// second CA whose "stranger" certificate trusts only that CA; it returns TLS settings by name.
func pki(t *testing.T) map[string]TLS {
	t.Helper()
	dir := t.TempDir()
	now := clock.Real{}.Now()
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	ca, err := devcerts.NewCA("ca", now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	other, err := devcerts.NewCA("other", now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	caPath, otherPath := write("ca.pem", ca.CertPEM), write("other-ca.pem", other.CertPEM)
	out := map[string]TLS{}
	for name, c := range map[string]struct {
		ca       *devcerts.CA
		trust    string
		from, to time.Time
	}{
		"server":   {ca, caPath, now.Add(-time.Hour), now.Add(time.Hour)},
		"client":   {ca, caPath, now.Add(-time.Hour), now.Add(time.Hour)},
		"expired":  {ca, caPath, now.Add(-2 * time.Hour), now.Add(-time.Hour)},
		"stranger": {other, otherPath, now.Add(-time.Hour), now.Add(time.Hour)},
	} {
		certPEM, keyPEM, err := c.ca.Issue(name, []string{"localhost", "127.0.0.1"}, c.from, c.to)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = TLS{Cert: write(name+".pem", certPEM), Key: write(name+"-key.pem", keyPEM), CA: c.trust, ClientAuth: "require"}
	}
	return out
}

// handshake runs one TLS handshake over loopback TCP and returns the server side's error.
func handshake(t *testing.T, server, client *tls.Config) error {
	t.Helper()
	ctx := t.Context()
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	client = client.Clone()
	client.ServerName = "localhost"
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			return
		}
		c := tls.Client(conn, client)
		_ = c.HandshakeContext(ctx) // the server side reports the outcome
		_ = c.Close()
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	s := tls.Server(conn, server)
	_ = s.SetDeadline(clock.Real{}.Now().Add(5 * time.Second))
	err = s.HandshakeContext(ctx)
	if err == nil {
		// TLS 1.3 servers verify the client certificate after the client's Finished: read once so
		// a rejected client surfaces here too.
		_ = s.SetReadDeadline(clock.Real{}.Now().Add(200 * time.Millisecond))
		if _, rerr := s.Read(make([]byte, 1)); rerr != nil && !isTimeoutOrEOF(rerr) {
			err = rerr
		}
	}
	_ = s.Close()
	<-done
	return err
}

func isTimeoutOrEOF(err error) bool {
	var ne net.Error
	if ok := asNetErr(err, &ne); ok && ne.Timeout() {
		return true
	}
	return strings.Contains(err.Error(), "EOF")
}

func asNetErr(err error, target *net.Error) bool {
	ne, ok := err.(net.Error) //nolint:errorlint // tls returns the net.Error unwrapped
	if ok {
		*target = ne
	}
	return ok
}

func TestTLS_PlaintextWhenUnset(t *testing.T) {
	t.Parallel()
	if cfg, err := (TLS{}).ServerConfig(true); cfg != nil || err != nil {
		t.Errorf("server: %v, %v; want nil, nil (plaintext)", cfg, err)
	}
	if cfg, err := (TLS{}).ClientConfig(); cfg != nil || err != nil {
		t.Errorf("client: %v, %v; want nil, nil (plaintext)", cfg, err)
	}
}

// TestTLS_MutualAuthentication (09.01 §8): an internal listener with FF_TLS_CLIENT_AUTH=require
// accepts a client certificate from its CA and rejects none, an expired one and another CA's.
func TestTLS_MutualAuthentication(t *testing.T) {
	t.Parallel()
	p := pki(t)
	server, err := p["server"].ServerConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	client := func(s TLS) *tls.Config {
		t.Helper()
		cfg, err := s.ClientConfig()
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	if err := handshake(t, server, client(p["client"])); err != nil {
		t.Errorf("valid client certificate: %v", err)
	}
	noCert := p["client"]
	noCert.Cert, noCert.Key = "", ""
	strangerCert := p["stranger"]
	strangerCert.CA = p["client"].CA // trusts the server, presents another CA's certificate
	for name, cfg := range map[string]*tls.Config{
		"no certificate": client(noCert),
		"expired":        client(p["expired"]),
		"another CA":     client(strangerCert),
	} {
		if err := handshake(t, server, cfg); err == nil {
			t.Errorf("%s: handshake accepted", name)
		}
	}
	// The REST listener (not internal) never asks for a client certificate.
	rest, err := p["server"].ServerConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := handshake(t, rest, client(noCert)); err != nil {
		t.Errorf("REST listener without client certificate: %v", err)
	}
	// A client that trusts only another CA refuses the server.
	if err := handshake(t, rest, client(p["stranger"])); err == nil {
		t.Error("client accepted a server from an untrusted CA")
	}
}

func TestTLS_FileErrorsNameTheVariable(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "missing.pem")
	if _, err := (TLS{Cert: missing, Key: missing}).ServerConfig(false); err == nil || !strings.Contains(err.Error(), "FF_TLS_CERT") {
		t.Errorf("missing certificate: %v", err)
	}
	if _, err := (TLS{CA: missing}).ClientConfig(); err == nil || !strings.Contains(err.Error(), "FF_TLS_CA") {
		t.Errorf("missing CA: %v", err)
	}
}

// TestLoad_ProdRefusesInsecureDefaults (09.01 §8): FF_ENV=prod refuses the published dev admin
// key, the dev default DSNs, DSNs that allow plaintext and plaintext internal gRPC; only
// FF_ALLOW_PLAINTEXT=true relaxes the transport rules, never the credential ones.
func TestLoad_ProdRefusesInsecureDefaults(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		env   map[string]string
		unset []string
		want  []string
	}{
		{"published dev admin key", map[string]string{"FF_ADMIN_BOOTSTRAP_KEY": "ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc"}, nil, []string{"FF_ADMIN_BOOTSTRAP_KEY"}},
		{"dev default DSN", nil, []string{"FF_PG_DSN"}, []string{"FF_PG_DSN"}},
		{"dev default DSN with plaintext allowed", map[string]string{"FF_ALLOW_PLAINTEXT": "true"}, []string{"FF_MD_PG_DSN"}, []string{"FF_MD_PG_DSN"}},
		{"sslmode=disable", map[string]string{"FF_PG_DSN": "postgres://ff:pw@db:5432/flowforge?sslmode=disable"}, nil, []string{"FF_PG_DSN"}},
		{"no sslmode (pgx prefers, may fall back)", map[string]string{"FF_PG_DSN": "postgres://ff:pw@db:5432/flowforge"}, nil, []string{"FF_PG_DSN"}},
		{"plaintext listeners", nil, []string{"FF_TLS_CERT", "FF_TLS_KEY", "FF_TLS_CA", "FF_TLS_CLIENT_AUTH"}, []string{"FF_TLS_CERT", "FF_TLS_CLIENT_AUTH"}},
		{"TLS without client certificates", map[string]string{"FF_TLS_CLIENT_AUTH": "none"}, nil, []string{"FF_TLS_CLIENT_AUTH"}},
		{"AI token over http", map[string]string{"FF_AI_TOKEN": "t"}, nil, []string{"FF_AI_URL"}},
	} {
		_, err := Load[API](envOpts(prodAPI(c.env, c.unset...)))
		if got := validationFields(t, err); !slices.Equal(got, c.want) {
			t.Errorf("%s: fields %v, want %v", c.name, got, c.want)
		}
	}
	plain := prodAPI(map[string]string{"FF_ALLOW_PLAINTEXT": "true", "FF_PG_DSN": "postgres://ff:pw@db:5432/flowforge?sslmode=disable"},
		"FF_TLS_CERT", "FF_TLS_KEY", "FF_TLS_CA", "FF_TLS_CLIENT_AUTH")
	if _, err := Load[API](envOpts(plain)); err != nil {
		t.Errorf("FF_ALLOW_PLAINTEXT=true: %v", err)
	}
	if _, err := Load[API](envOpts(prodAPI(map[string]string{"FF_AI_TOKEN": "t", "FF_AI_URL": "https://ai-ops:8443"}))); err != nil {
		t.Errorf("AI token over https: %v", err)
	}
	// The dev defaults still load outside prod.
	if _, err := Load[API](envOpts(map[string]string{"FF_ADMIN_BOOTSTRAP_KEY": "ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc"})); err != nil {
		t.Errorf("dev: %v", err)
	}
	// The listed dev DSNs are the struct defaults (so the rule tracks them).
	def, err := Load[API](envOpts(nil))
	if err != nil || !devDefaultDSNs[def.PGDSN.Reveal()] || !devDefaultDSNs[def.MDDSN.Reveal()] {
		t.Errorf("devDefaultDSNs no longer match the FF_PG_DSN/FF_MD_PG_DSN defaults (%v)", err)
	}

	worker := map[string]string{"FF_ENV": "prod", "FF_WORKER_ID": "w", "FF_WORKER_QUEUES": "default", "FF_WORKER_CAPACITY": "1", "FF_API_GRPC_TARGET": "api:9090"}
	worker["FF_AI_TOKEN"] = "t" // the default FF_AI_URL is http
	_, err = Load[Worker](envOpts(worker))
	if got := validationFields(t, err); !slices.Equal(got, []string{"FF_WORKER_TOKEN", "FF_TLS_CA", "FF_AI_URL"}) {
		t.Errorf("worker in prod without token or TLS: fields %v", got)
	}
	sched := map[string]string{"FF_ENV": "prod", "FF_PG_DSN": "postgres://ff:pw@db:5432/flowforge?sslmode=require", "FF_COORDINATION": "raft"}
	_, err = Load[Scheduler](envOpts(sched))
	if got := validationFields(t, err); !slices.Equal(got, []string{"FF_TLS_CA"}) {
		t.Errorf("raft scheduler in prod without TLS: fields %v", got)
	}
	sched["FF_COORDINATION"] = "local" // dials no gRPC
	if _, err := Load[Scheduler](envOpts(sched)); err != nil {
		t.Errorf("local scheduler in prod: %v", err)
	}
}

// TestLoad_SecretFiles (09.01): every secret variable X can come from the file named by X_FILE
// (Docker/Kubernetes secrets), trailing newline trimmed; setting both is an error, and the error
// for an unreadable file names the variable without quoting any content.
func TestLoad_SecretFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "admin-key")
	if err := os.WriteFile(keyFile, []byte("ff_abc_secretvalue\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load[API](envOpts(map[string]string{"FF_ADMIN_BOOTSTRAP_KEY_FILE": keyFile}))
	if err != nil || cfg.AdminBootstrapKey.Reveal() != "ff_abc_secretvalue" {
		t.Fatalf("from file: %q, %v", cfg.AdminBootstrapKey.Reveal(), err)
	}
	if got := cfg.Redacted()["FF_ADMIN_BOOTSTRAP_KEY"]; got != "***" {
		t.Errorf("redacted = %q", got)
	}
	_, err = Load[API](envOpts(map[string]string{"FF_ADMIN_BOOTSTRAP_KEY_FILE": keyFile, "FF_ADMIN_BOOTSTRAP_KEY": "ff_abc_other"}))
	if got := validationFields(t, err); !slices.Equal(got, []string{"FF_ADMIN_BOOTSTRAP_KEY"}) {
		t.Errorf("both set: fields %v", got)
	}
	_, err = Load[API](envOpts(map[string]string{"FF_PG_DSN_FILE": filepath.Join(dir, "missing")}))
	if got := validationFields(t, err); !slices.Equal(got, []string{"FF_PG_DSN"}) {
		t.Errorf("unreadable file: fields %v", got)
	}
	// Only secrets take _FILE: a plain setting's _FILE variable is ignored like any unknown variable.
	if cfg, err := Load[API](envOpts(map[string]string{"FF_API_HTTP_ADDR_FILE": keyFile})); err != nil || cfg.HTTPAddr != ":8080" {
		t.Errorf("non-secret _FILE: %q, %v", cfg.HTTPAddr, err)
	}
}

func TestLoad_TLSConsistency(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		env  map[string]string
		want []string
	}{
		{map[string]string{"FF_TLS_CERT": "c.pem"}, []string{"FF_TLS_KEY"}},
		// A certificate without a CA would serve TLS but dial its peers in plain text (Raft could not
		// form a cluster), so the CA is required with it.
		{map[string]string{"FF_TLS_CERT": "c.pem", "FF_TLS_KEY": "k.pem"}, []string{"FF_TLS_CA"}},
		{map[string]string{"FF_TLS_CLIENT_AUTH": "require"}, []string{"FF_TLS_CLIENT_AUTH"}},
		{map[string]string{"FF_TLS_CLIENT_AUTH": "optional"}, []string{"FF_TLS_CLIENT_AUTH"}},
	} {
		_, err := Load[API](envOpts(c.env))
		if got := validationFields(t, err); !slices.Equal(got, c.want) {
			t.Errorf("%v: fields %v, want %v", c.env, got, c.want)
		}
	}
	if _, err := Load[API](envOpts(map[string]string{"FF_TLS_CERT": "c.pem", "FF_TLS_KEY": "k.pem", "FF_TLS_CA": "ca.pem", "FF_TLS_CLIENT_AUTH": "require"})); err != nil {
		t.Errorf("complete TLS settings: %v", err)
	}
}
