package config

// Kafka configures a Kafka client (task 05.01): `flowforgectl topics ensure`, and the producers and
// consumers built with internal/kafka. Services that already carry FF_KAFKA_BROKERS (Scheduler,
// Worker, Processor) read the same variable.
type Kafka struct {
	Brokers  []string `env:"FF_KAFKA_BROKERS" default:"localhost:9092" validate:"required,addr"`
	ClientID string   `env:"FF_KAFKA_CLIENT_ID" default:"flowforge"`
	// SecurityProtocol is Kafka's security.protocol (09.01): SSL and SASL_SSL encrypt (verifying
	// brokers against FF_KAFKA_TLS_CA, or the system roots when it is empty); the SASL ones
	// authenticate with FF_KAFKA_SASL_*. The dev stack stays PLAINTEXT.
	SecurityProtocol string `env:"FF_KAFKA_SECURITY_PROTOCOL" default:"PLAINTEXT" validate:"oneof=PLAINTEXT SSL SASL_PLAINTEXT SASL_SSL"`
	TLSCA            string `env:"FF_KAFKA_TLS_CA"`
	SASLMechanism    string `env:"FF_KAFKA_SASL_MECHANISM" default:"SCRAM-SHA-512" validate:"oneof=PLAIN SCRAM-SHA-256 SCRAM-SHA-512"`
	SASLUsername     string `env:"FF_KAFKA_SASL_USERNAME"`
	SASLPassword     Secret `env:"FF_KAFKA_SASL_PASSWORD"`
}
