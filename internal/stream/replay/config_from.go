package replay

import (
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
)

// ConfigFrom is the Config of replays of topic under cfg (FF_STREAM_*, FF_REPLAY_*): the live
// processor's stream settings, so a replay processes ticks as the live run does. Used by
// flowforgectl replay (05.07) and the worker's REPLAY_RANGE handler (05.10).
func ConfigFrom(cfg config.Replay, topic string) Config {
	return Config{
		Topic: topic, InvalidTopic: producer.TopicInvalid, MaxEventsPerSec: cfg.MaxEventsPerSec,
		Pipeline: processor.Config{
			BatchSize: cfg.BatchSize, BatchMaxWait: cfg.BatchMaxWait, AllowedLateness: cfg.AllowedLateness,
			MaxLateness: cfg.MaxLateness, KeepRaw: cfg.KeepRaw == "true", QueueDepth: cfg.QueueDepth,
			DecodeWorkers: cfg.DecodeWorkers, PersistWorkers: cfg.PersistWorkers, CommitInterval: cfg.CommitInterval,
			ShutdownTimeout: cfg.ShutdownTimeout,
		},
		Aggregator: aggregator.Config{ProvisionalInterval: cfg.ProvisionalInterval, AllowedLateness: cfg.AllowedLateness, MaxDirty: cfg.DirtyMax},
	}
}
