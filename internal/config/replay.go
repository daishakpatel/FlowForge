package config

// Replay configures market-data replays (task 05.07): `flowforgectl replay` and, from 05.10, the
// REPLAY_RANGE task handler. A replay runs the processor's own stages, so it reads the
// processor's stream settings (FF_STREAM_*, FF_SHUTDOWN_TIMEOUT, FF_MD_PG_DSN, Kafka).
type Replay struct {
	Processor
	// MaxEventsPerSec caps how many records a replay reads, and so writes, each second, to spare
	// the live processor's database.
	MaxEventsPerSec int `env:"FF_REPLAY_MAX_EVENTS_PER_SEC" default:"5000" validate:"positive"`
}

// Redacted returns every variable with secrets masked, for logs.
func (c Replay) Redacted() map[string]string { return redacted(c) }
