package internalread

import (
	"sync"
	"time"
)

// Where a fact was read from (its source field).
const (
	SourcePostgres     = "postgres"     // the FlowForge database
	SourceTimescale    = "timescaledb"  // the market-data database
	SourceKafka        = "kafka"        // consumer-group lag
	SourceStream       = "stream"       // the pipeline view: Kafka, the processor and TimescaleDB
	SourceCoordination = "coordination" // the scheduler fence, Raft and the worker leases
)

// Fact is a single-record read: the record, the ref that cites it, its source and when it
// was read. Its ref also goes in the X-FlowForge-Evidence-Ref header.
type Fact struct {
	Data        any       `json:"data"`
	EvidenceRef string    `json:"evidence_ref"`
	Source      string    `json:"source"`
	FetchedAt   time.Time `json:"fetched_at"`
}

// Item is one record of a list, with the ref that cites it.
type Item struct {
	EvidenceRef string `json:"evidence_ref"`
	Data        any    `json:"data"`
}

// Facts is a list read; NextCursor is null on the last page.
type Facts struct {
	Items      []Item    `json:"items"`
	NextCursor *string   `json:"next_cursor"`
	Source     string    `json:"source"`
	FetchedAt  time.Time `json:"fetched_at"`
}

// AuditSampler decides which internal reads get an AI_READ audit row: the first of each
// (key, investigation) pair. Every read is still logged at debug. It remembers at most limit
// pairs and forgets them all when full, so a long-lived process audits a pair again now and
// then rather than growing without bound.
type AuditSampler struct {
	mu    sync.Mutex
	limit int
	seen  map[[2]string]struct{}
}

// NewAuditSampler returns a sampler that remembers at most limit pairs.
func NewAuditSampler(limit int) *AuditSampler {
	return &AuditSampler{limit: limit, seen: map[[2]string]struct{}{}}
}

// First reports whether this is the first read of the pair it remembers.
func (s *AuditSampler) First(keyID, investigation string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := [2]string{keyID, investigation}
	if _, ok := s.seen[k]; ok {
		return false
	}
	if len(s.seen) >= s.limit {
		clear(s.seen)
	}
	s.seen[k] = struct{}{}
	return true
}

// Forget drops a pair, so its next read is first again: for an audit write that failed.
func (s *AuditSampler) Forget(keyID, investigation string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.seen, [2]string{keyID, investigation})
}
