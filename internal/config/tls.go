package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
)

// TLS is a service's transport security (task 09.01, 00E §6, docs/security/hardening.md). The
// variables name PEM files; their contents (a private key) are read at startup and never logged.
// Empty FF_TLS_CERT means plaintext listeners; empty FF_TLS_CA means plaintext dials. One
// certificate is the service's identity for both serving and dialing (mTLS needs both).
type TLS struct {
	Cert string `env:"FF_TLS_CERT"`
	Key  string `env:"FF_TLS_KEY"`
	CA   string `env:"FF_TLS_CA"`
	// ClientAuth "require" makes the internal gRPC listeners (worker API, Raft peer and client)
	// demand a client certificate signed by FF_TLS_CA. The REST listener never does.
	ClientAuth string `env:"FF_TLS_CLIENT_AUTH" default:"none" validate:"oneof=none require"`
	// AllowPlaintext lets FF_ENV=prod start without TLS and with non-TLS Postgres DSNs: an explicit
	// opt-out for a deployment whose network does the encryption.
	AllowPlaintext string `env:"FF_ALLOW_PLAINTEXT" default:"false" validate:"oneof=true false"`
}

// ServerConfig is the listener's TLS configuration, or nil for plaintext (no FF_TLS_CERT).
// Internal listeners require a verified client certificate when FF_TLS_CLIENT_AUTH=require.
func (t TLS) ServerConfig(internal bool) (*tls.Config, error) {
	if t.Cert == "" {
		return nil, nil //nolint:nilnil // nil means plaintext, documented above
	}
	pair, err := tls.LoadX509KeyPair(t.Cert, t.Key)
	if err != nil {
		return nil, fmt.Errorf("FF_TLS_CERT/FF_TLS_KEY: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	if internal && t.ClientAuth == "require" {
		if cfg.ClientCAs, err = t.pool(); err != nil {
			return nil, err
		}
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ClientConfig is the dialer's TLS configuration, or nil for plaintext (no FF_TLS_CA): servers
// are verified against FF_TLS_CA, and FF_TLS_CERT is presented when set (mTLS).
func (t TLS) ClientConfig() (*tls.Config, error) {
	if t.CA == "" {
		return nil, nil //nolint:nilnil // nil means plaintext, documented above
	}
	roots, err := t.pool()
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	if t.Cert != "" {
		pair, err := tls.LoadX509KeyPair(t.Cert, t.Key)
		if err != nil {
			return nil, fmt.Errorf("FF_TLS_CERT/FF_TLS_KEY: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

func (t TLS) pool() (*x509.CertPool, error) {
	b, err := os.ReadFile(t.CA) //nolint:gosec // G304: the operator names the CA file through FF_TLS_CA
	if err != nil {
		return nil, fmt.Errorf("FF_TLS_CA: %w", err)
	}
	p := x509.NewCertPool()
	if !p.AppendCertsFromPEM(b) {
		return nil, errors.New("FF_TLS_CA: no PEM certificate in the file")
	}
	return p, nil
}

// check reports inconsistent settings in any environment.
func (t TLS) check() []FieldError {
	var errs []FieldError
	if (t.Cert == "") != (t.Key == "") {
		errs = append(errs, FieldError{Env: "FF_TLS_KEY", Msg: "FF_TLS_CERT and FF_TLS_KEY must be set together"})
	}
	if t.Cert != "" && t.Key != "" && t.CA == "" { // else the service serves TLS but dials its peers in plain text
		errs = append(errs, FieldError{Env: "FF_TLS_CA", Msg: "FF_TLS_CERT needs FF_TLS_CA, the CA that verifies the services this one calls"})
	}
	if t.ClientAuth == "require" && (t.CA == "" || t.Cert == "") {
		errs = append(errs, FieldError{Env: "FF_TLS_CLIENT_AUTH", Msg: "require needs FF_TLS_CA and FF_TLS_CERT"})
	}
	return errs
}

// prodListener is the FF_ENV=prod rule for a service that serves internal gRPC (API, Raft):
// TLS with client certificates, unless FF_ALLOW_PLAINTEXT=true.
func (t TLS) prodListener(env string) []FieldError {
	if env != EnvProd || t.AllowPlaintext == "true" {
		return nil
	}
	var errs []FieldError
	if t.Cert == "" || t.CA == "" {
		errs = append(errs, FieldError{Env: "FF_TLS_CERT", Msg: "TLS is required when FF_ENV=prod: set FF_TLS_CERT, FF_TLS_KEY and FF_TLS_CA (or FF_ALLOW_PLAINTEXT=true)"})
	}
	if t.ClientAuth != "require" {
		errs = append(errs, FieldError{Env: "FF_TLS_CLIENT_AUTH", Msg: "must be require when FF_ENV=prod (or FF_ALLOW_PLAINTEXT=true)"})
	}
	return errs
}

// prodClient is the FF_ENV=prod rule for a service that dials internal gRPC (scheduler, worker):
// verify servers and present a certificate, unless FF_ALLOW_PLAINTEXT=true.
func (t TLS) prodClient(env string) []FieldError {
	if env != EnvProd || t.AllowPlaintext == "true" || (t.CA != "" && t.Cert != "") {
		return nil
	}
	return []FieldError{{Env: "FF_TLS_CA", Msg: "TLS is required when FF_ENV=prod: set FF_TLS_CA, FF_TLS_CERT and FF_TLS_KEY (or FF_ALLOW_PLAINTEXT=true)"}}
}

// prodAIURL is the FF_ENV=prod rule for a service that sends FF_AI_TOKEN to FF_AI_URL: https,
// unless FF_ALLOW_PLAINTEXT=true, so the bearer token never crosses the network in clear text.
func (t TLS) prodAIURL(env, url string, token Secret) []FieldError {
	if env != EnvProd || t.AllowPlaintext == "true" || token.Reveal() == "" || strings.HasPrefix(url, "https://") {
		return nil
	}
	return []FieldError{{Env: "FF_AI_URL", Msg: "must be https when FF_AI_TOKEN is set and FF_ENV=prod (or FF_ALLOW_PLAINTEXT=true)"}}
}

// devDefaultDSNs are the dev databases' DSNs, the config defaults (their passwords are public).
var devDefaultDSNs = map[string]bool{
	"postgres://flowforge:flowforge@localhost:5432/flowforge?sslmode=disable": true,
	"postgres://md:md@localhost:5433/marketdata?sslmode=disable":              true,
}

// devKeyIDs are the key ids of the API keys published in docker-compose.yml (dev-only).
var devKeyIDs = []string{"devcompose27", "aidevcompose"}

// devKey reports whether token is one of the published dev keys.
func devKey(token string) bool {
	for _, id := range devKeyIDs {
		if strings.HasPrefix(token, "ff_"+id+"_") {
			return true
		}
	}
	return false
}

// prodSecrets is the FF_ENV=prod rule for database DSNs (variable name → value): never a dev
// default, and TLS-only unless FF_ALLOW_PLAINTEXT=true.
func prodSecrets(env string, t TLS, dsns map[string]string) []FieldError {
	if env != EnvProd {
		return nil
	}
	var errs []FieldError
	for _, name := range slices.Sorted(maps.Keys(dsns)) {
		if devDefaultDSNs[dsns[name]] {
			errs = append(errs, FieldError{Env: name, Msg: "is the dev default (public password); set it when FF_ENV=prod"})
			continue
		}
		errs = append(errs, t.prodDSN(env, name, dsns[name])...)
	}
	return errs
}

// prodDSN is the FF_ENV=prod rule for a Postgres DSN: it must require TLS (sslmode=require,
// verify-ca or verify-full) unless FF_ALLOW_PLAINTEXT=true. pgx defaults to prefer, which falls
// back to plaintext.
func (t TLS) prodDSN(env, name, dsn string) []FieldError {
	if env != EnvProd || t.AllowPlaintext == "true" || dsn == "" {
		return nil
	}
	if u, err := url.Parse(dsn); err == nil {
		switch strings.ToLower(u.Query().Get("sslmode")) {
		case "require", "verify-ca", "verify-full":
			return nil
		}
	}
	return []FieldError{{Env: name, Msg: "must use sslmode=require, verify-ca or verify-full when FF_ENV=prod (or FF_ALLOW_PLAINTEXT=true)"}}
}
