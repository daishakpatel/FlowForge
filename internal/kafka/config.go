// Package kafka wraps franz-go (ADR-010) for every FlowForge producer and consumer (task 05.01):
// clients with the project's delivery settings, W3C traceparent headers, and the idempotent topic
// bootstrap behind `make topics`. Topics and their keys are in 00E §7 and deploy/kafka/topics.yaml.
package kafka

import (
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/daishakpatel/flowforge/internal/config"
)

// Config is the client configuration, loaded from the environment with config.Load[config.Kafka]
// (FF_KAFKA_BROKERS, FF_KAFKA_CLIENT_ID, FF_KAFKA_SECURITY_PROTOCOL; 00E §6).
type Config = config.Kafka

// dialTimeout bounds each connection attempt to a broker.
const dialTimeout = 5 * time.Second

// clientOpts returns the options every client shares. It rejects a config the loader would have
// rejected too, for callers that build a Config by hand.
func clientOpts(cfg Config) ([]kgo.Opt, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers (FF_KAFKA_BROKERS)")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.DialTimeout(dialTimeout),
	}
	switch cfg.SecurityProtocol {
	case "PLAINTEXT", "SASL_PLAINTEXT":
	case "SSL", "SASL_SSL":
		tc, err := config.TLS{CA: cfg.TLSCA}.ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("kafka: FF_KAFKA_TLS_CA: %w", err)
		}
		if tc == nil { // no FF_KAFKA_TLS_CA: verify brokers against the system roots
			tc = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		opts = append(opts, kgo.DialTLSConfig(tc))
	default:
		return nil, fmt.Errorf("kafka: unknown security protocol %q", cfg.SecurityProtocol)
	}
	if strings.HasPrefix(cfg.SecurityProtocol, "SASL_") {
		m, err := saslMechanism(cfg)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.SASL(m))
	}
	return opts, nil
}

// saslMechanism builds the FF_KAFKA_SASL_MECHANISM authenticator from the username and password.
func saslMechanism(cfg Config) (sasl.Mechanism, error) {
	if cfg.SASLUsername == "" || cfg.SASLPassword == "" {
		return nil, errors.New("kafka: SASL needs FF_KAFKA_SASL_USERNAME and FF_KAFKA_SASL_PASSWORD")
	}
	user, pass := cfg.SASLUsername, cfg.SASLPassword.Reveal()
	switch cfg.SASLMechanism {
	case "PLAIN":
		return plain.Auth{User: user, Pass: pass}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: user, Pass: pass}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: user, Pass: pass}.AsSha512Mechanism(), nil
	}
	return nil, fmt.Errorf("kafka: unknown SASL mechanism %q", cfg.SASLMechanism)
}

// NewAdmin returns an admin client (topic management). Close it when done.
func NewAdmin(cfg Config) (*kadm.Client, error) {
	opts, err := clientOpts(cfg)
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka admin client: %w", err)
	}
	return kadm.NewClient(cl), nil
}
