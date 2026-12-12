// Package dashboards generates FlowForge's Grafana dashboards (task 08.02): nine dashboards as
// deterministic JSON (sorted keys, no volatile ids), written to deploy/grafana/dashboards by
// make dashboards and checked against metrics/catalogue.yaml by the package's tests.
//
// In queries, $sel stands for the job and instance template variables' selector.
package dashboards

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Datasource is the provisioned Prometheus datasource (deploy/grafana/provisioning/datasources).
var Datasource = map[string]any{"type": "prometheus", "uid": "prometheus"}

const sel = `job=~"$job",instance=~"$instance"`

type query struct{ expr, legend string }

type panel struct {
	title, kind, unit string // kind: timeseries or stat
	queries           []query
}

func q(expr, legend string) query { return query{expr, legend} }

func ts(title, unit string, qs ...query) panel { return panel{title, "timeseries", unit, qs} }

func stat(title, unit string, qq query) panel { return panel{title, "stat", unit, []query{qq}} }

// rate is the usual counter panel query: sum by (by) of the per-second rate of metric.
func rate(metric, by string) string {
	return fmt.Sprintf(`sum by (%s) (rate(%s{$sel}[$__rate_interval]))`, by, metric)
}

// p95 is the 95th percentile of a histogram, by the given labels.
func p95(metric, by string) string { return quantile("0.95", metric, by) }

// quantile is the φ-quantile of a histogram, by the given labels.
func quantile(phi, metric, by string) string {
	b := "le"
	if by != "" {
		b += ", " + by
	}
	return fmt.Sprintf(`histogram_quantile(%s, sum by (%s) (rate(%s_bucket{$sel}[$__rate_interval])))`, phi, b, metric)
}

type board struct {
	file, uid, title, description string
	jobs                          []string // the job variable's choices; none means every job
	symbol                        bool     // add the top-N symbol variable
	panels                        []panel
}

func boards() []board {
	return []board{
		{"overview.json", "ff-overview", "FlowForge / Platform overview", "Targets, API traffic, runs and the AI copilot at a glance.", nil, false, []panel{
			stat("Targets up", "none", q(`sum(up{$sel})`, "")),
			stat("Targets down", "none", q(`count(up{$sel} == 0) or vector(0)`, "")),
			stat("Workers registered", "none", q(`max(flowforge_workers_registered)`, "")),
			stat("Scheduler epoch", "none", q(`max(flowforge_scheduler_epoch)`, "")),
			ts("API requests by code", "reqps", q(`sum by (code) (flowforge:http_requests:rate5m{$sel})`, "{{code}}")),
			ts("Runs finished by status", "ops", q(rate("flowforge_workflows_completed_total", "status"), "{{status}}")),
			ts("AI investigations by outcome", "ops", q(rate("flowforge_ai_investigations_total", "outcome"), "{{outcome}}")),
			ts("Resident memory", "bytes", q(`process_resident_memory_bytes{$sel}`, "{{job}} {{instance}}")),
		}},
		{"workflows.json", "ff-workflows", "FlowForge / Workflow runs and tasks", "Run and task throughput, retries and durations.", []string{"api", "scheduler", "worker"}, false, []panel{
			ts("Runs started and finished", "ops",
				q(`sum(rate(flowforge_workflows_started_total{$sel}[$__rate_interval]))`, "started"),
				q(rate("flowforge_workflows_completed_total", "status"), "{{status}}")),
			ts("Task transitions by status", "ops", q(`sum by (status) (flowforge:tasks:rate5m{$sel})`, "{{status}}")),
			ts("Retries dispatched", "ops", q(`sum(rate(flowforge_tasks_retried_total{$sel}[$__rate_interval]))`, "retries")),
			ts("Worker task outcomes", "ops", q(rate("flowforge_worker_task_outcomes_total", "outcome"), "{{outcome}}")),
			ts("Run duration p50, p95, p99", "s",
				q(quantile("0.5", "flowforge_workflow_duration_seconds", ""), "p50"),
				q(p95("flowforge_workflow_duration_seconds", ""), "p95"),
				q(quantile("0.99", "flowforge_workflow_duration_seconds", ""), "p99")),
			ts("Task duration p95 by type", "s", q(p95("flowforge_task_duration_seconds", "task_type"), "{{task_type}}")),
		}},
		{"scheduler.json", "ff-scheduler", "FlowForge / Scheduler and leadership", "Who leads, its epoch, the loops and their queues.", []string{"scheduler"}, false, []panel{
			ts("Leader", "none", q(`flowforge_scheduler_is_leader{$sel}`, "{{instance}}")),
			ts("Epoch", "none", q(`flowforge_scheduler_epoch{$sel}`, "{{instance}}")),
			ts("Leader changes", "none", q(`sum by (instance) (increase(flowforge_leader_changes_total{$sel}[$__rate_interval]))`, "{{instance}}")),
			ts("Tick duration p95", "s", q(p95("flowforge_scheduler_tick_duration_seconds", "instance"), "{{instance}}")),
			ts("Queue depth", "none", q(`sum by (queue) (flowforge_scheduler_queue_depth{$sel})`, "{{queue}}")),
			ts("Loop errors", "ops", q(rate("flowforge_loop_errors_total", "loop"), "{{loop}}")),
			ts("Cron fires", "ops", q(rate("flowforge_cron_fires_total", "outcome"), "{{outcome}}")),
			ts("Retention: rows deleted", "none", q(`sum by (kind) (increase(flowforge_retention_deleted_rows_total{$sel}[$__rate_interval]))`, "{{kind}}")),
		}},
		{"workers.json", "ff-workers", "FlowForge / Workers and leases", "Registered workers, their load, heartbeats and expired leases.", []string{"api", "scheduler", "worker"}, false, []panel{
			stat("Workers registered", "none", q(`max(flowforge_workers_registered)`, "")),
			ts("Active tasks per worker", "none", q(`flowforge_worker_active_tasks{$sel}`, "{{instance}}")),
			ts("Workers lost (lease expired)", "none", q(`sum(increase(flowforge_worker_lease_expired_total{$sel}[$__rate_interval]))`, "lost")),
			ts("Heartbeat failures", "ops", q(rate("flowforge_worker_lease_renewal_failures_total", "job, instance"), "{{job}} {{instance}}")),
			ts("Stale attempt rejections", "ops", q(`sum(rate(flowforge_stale_attempt_rejections_total{$sel}[$__rate_interval]))`, "rejected")),
			ts("Worker API calls by method and code", "reqps", q(rate("flowforge_grpc_requests_total", "method, code"), "{{method}} {{code}}")),
			ts("Log lines dropped", "ops", q(`sum by (instance) (rate(flowforge_worker_log_lines_dropped_total{$sel}[$__rate_interval]))`, "{{instance}}")),
		}},
		{"raft.json", "ff-raft", "FlowForge / Raft", "The 3-node Raft KV: leadership, log progress, peers and latency.", []string{"raft"}, false, []panel{
			ts("Leader", "none", q(`flowforge_raft_is_leader{$sel}`, "{{instance}}")),
			ts("Term", "none", q(`flowforge_raft_term{$sel}`, "{{instance}}")),
			ts("Commit and applied index", "none",
				q(`flowforge_raft_commit_index{$sel}`, "commit {{instance}}"),
				q(`flowforge_raft_applied_index{$sel}`, "applied {{instance}}")),
			ts("Proposals pending", "none", q(`flowforge_raft_proposals_pending{$sel}`, "{{instance}}")),
			ts("Peers unreachable", "none", q(`sum by (instance, peer) (flowforge_raft_peer_unreachable{$sel})`, "{{instance}} → {{peer}}")),
			ts("Write and apply p95", "s",
				q(p95("flowforge_raft_write_duration_seconds", ""), "write"),
				q(p95("flowforge_raft_apply_duration_seconds", ""), "apply")),
			ts("Requests by method and code", "reqps", q(rate("flowforge_raft_requests_total", "method, code"), "{{method}} {{code}}")),
			ts("Leader changes, snapshots, leases swept", "none",
				q(`sum(increase(flowforge_raft_leader_changes_total{$sel}[$__rate_interval]))`, "leader changes"),
				q(`sum(increase(flowforge_raft_snapshot_total{$sel}[$__rate_interval]))`, "snapshots"),
				q(`sum by (outcome) (increase(flowforge_raft_leases_swept_total{$sel}[$__rate_interval]))`, "leases swept {{outcome}}")),
		}},
		{"kafka.json", "ff-kafka", "FlowForge / Kafka lag and producer", "Consumer lag, topic throughput and the tick producer.", []string{"kafka", "processor", "producer", "worker"}, false, []panel{
			stat("Brokers", "none", q(`max(kafka_brokers)`, "")),
			ts("Consumer group lag", "none", q(`sum by (consumergroup, topic) (kafka_consumergroup_lag{$sel})`, "{{consumergroup}} {{topic}}")),
			ts("Messages in by topic", "ops", q(`sum by (topic) (rate(kafka_topic_partition_current_offset{$sel}[$__rate_interval]))`, "{{topic}}")),
			ts("Processor lag by partition", "none", q(`sum by (partition) (flowforge_stream_lag{$sel})`, "{{partition}}")),
			ts("Producer events by result", "ops", q(rate("flowforge_producer_events_total", "result"), "{{result}}")),
			ts("Producer publish latency p95", "s", q(p95("flowforge_producer_publish_latency_seconds", ""), "p95")),
		}},
		{"marketdata.json", "ff-marketdata", "FlowForge / Market-data pipeline", "Ticks in, freshness per symbol, late and bad events, aggregation and writes.", []string{"processor", "producer"}, true, []panel{
			ts("Ticks inserted and duplicates", "ops",
				q(`sum(flowforge:stream_ticks_inserted:rate5m{$sel})`, "inserted"),
				q(`sum(rate(flowforge_stream_duplicates_total{$sel}[$__rate_interval]))`, "duplicates")),
			ts("Freshness by symbol", "s", q(`flowforge_stream_freshness_seconds{$sel,symbol=~"$symbol"}`, "{{symbol}}")),
			ts("Late events by disposition", "ops", q(rate("flowforge_stream_late_events_total", "disposition"), "{{disposition}}")),
			ts("Dead-lettered events by reason", "ops", q(rate("flowforge_stream_dlq_events_total", "reason"), "{{reason}}")),
			ts("Aggregates by result", "ops",
				q(rate("flowforge_stream_aggregates_total", "result"), "{{result}}"),
				q(`sum(rate(flowforge_stream_cascade_windows_total{$sel}[$__rate_interval]))`, "cascaded windows")),
			ts("Dirty windows and recompute p95", "none",
				q(`sum(flowforge_stream_dirty_windows{$sel})`, "dirty windows"),
				q(p95("flowforge_stream_recompute_seconds", ""), "recompute p95 (s)")),
			ts("Backpressure", "none",
				q(`max(flowforge_stream_backpressure_active{$sel})`, "active"),
				q(`sum(flowforge_stream_queued_batches{$sel})`, "queued batches")),
			ts("Commits and batch failures", "ops",
				q(rate("flowforge_stream_commits_total", "result"), "commit {{result}}"),
				q(rate("flowforge_stream_batch_failures_total", "stage"), "failed at {{stage}}")),
			ts("Database write p95", "s", q(p95("flowforge_stream_db_write_seconds", ""), "p95")),
		}},
		{"outbox-db.json", "ff-outbox-db", "FlowForge / Outbox and databases", "The event outbox, the services' database pools and queries, and Postgres and TimescaleDB through their exporters.", []string{"api", "scheduler", "processor", "postgres", "timescaledb"}, false, []panel{
			ts("Outbox backlog and oldest event", "none",
				q(`max(flowforge_outbox_backlog{$sel})`, "backlog"),
				q(`max(flowforge_outbox_oldest_age_seconds{$sel})`, "oldest (s)")),
			ts("Publish lag p95", "s", q(p95("flowforge_outbox_publish_lag_seconds", ""), "p95")),
			ts("Publish failures and dead letters", "ops",
				q(`sum(rate(flowforge_outbox_publish_failures_total{$sel}[$__rate_interval]))`, "failures"),
				q(`sum(rate(flowforge_outbox_dead_letters_total{$sel}[$__rate_interval]))`, "dead letters"),
				q(`sum(rate(flowforge_audit_write_failures_total{$sel}[$__rate_interval]))`, "audit write failures")),
			ts("Query p95 by service", "s", q(p95("flowforge_db_query_duration_seconds", "job"), "{{job}}")), // 08.03
			ts("Pool connections in use and limit", "none",
				q(`sum by (job) (flowforge_db_pool_acquired_connections{$sel})`, "{{job}} in use"),
				q(`sum by (job) (flowforge_db_pool_max_connections{$sel})`, "{{job}} limit")),
			ts("Time spent waiting for a connection", "s", q(rate("flowforge_db_pool_empty_acquire_wait_seconds_total", "job"), "{{job}}")),
			ts("Database up", "none", q(`pg_up{$sel}`, "{{job}}")),
			ts("Connections", "none", q(`sum by (job, datname) (pg_stat_database_numbackends{$sel})`, "{{job}} {{datname}}")),
			ts("Commits", "ops", q(`sum by (job, datname) (rate(pg_stat_database_xact_commit{$sel}[$__rate_interval]))`, "{{job}} {{datname}}")),
			ts("Database size", "bytes", q(`sum by (job, datname) (pg_database_size_bytes{$sel})`, "{{job}} {{datname}}")),
		}},
		{"ai.json", "ff-ai", "FlowForge / AI copilot", "Investigations, approvals, tools, model and embedding calls, tokens and retrieval.", []string{"aiops", "api", "worker"}, false, []panel{
			ts("Investigations by outcome", "ops", q(`sum by (outcome) (flowforge:ai_investigations:rate1h{$sel})`, "{{outcome}}")),
			ts("Investigation duration p95", "s", q(p95("flowforge_ai_investigation_duration_seconds", ""), "p95")),
			ts("Approvals by status", "ops", q(rate("flowforge_approvals_total", "status"), "{{status}}")),
			ts("Approvals awaiting a decision", "none", // 08.03
				q(`max(flowforge_approvals_pending{$sel})`, "pending"),
				q(`max(flowforge_approvals_oldest_pending_age_seconds{$sel})`, "oldest (s)")),
			ts("Tool calls by tool and outcome", "ops", q(rate("flowforge_ai_tool_calls_total", "tool, outcome"), "{{tool}} {{outcome}}")),
			ts("Tool call p95 by tool", "s", q(p95("flowforge_ai_tool_call_duration_seconds", "tool"), "{{tool}}")),
			ts("Provider calls by provider and outcome", "ops", q(rate("flowforge_ai_provider_calls_total", "provider, outcome"), "{{provider}} {{outcome}}")),
			ts("LLM tokens by kind", "ops", q(rate("flowforge_ai_llm_tokens_total", "kind"), "{{kind}}")),
			ts("Chunks retrieved p95", "none", q(p95("flowforge_ai_retrieval_results", ""), "p95")),
			ts("AI HTTP requests by route and status", "reqps", q(rate("flowforge_ai_http_requests_total", "route, status"), "{{route}} {{status}}")),
		}},
	}
}

// Generate returns every dashboard's JSON by file name.
func Generate() (map[string][]byte, error) {
	out := map[string][]byte{}
	for _, b := range boards() {
		doc, err := json.MarshalIndent(b.render(), "", "  ") // maps marshal with sorted keys
		if err != nil {
			return nil, fmt.Errorf("%s: %w", b.file, err)
		}
		out[b.file] = append(doc, '\n')
	}
	return out, nil
}

func (b board) render() map[string]any {
	var panels []any
	x, y, rowH := 0, 0, 0
	for i, p := range b.panels {
		w, h := 12, 8
		if p.kind == "stat" {
			w, h = 6, 4
		}
		if x+w > 24 {
			x, y, rowH = 0, y+rowH, 0
		}
		panels = append(panels, p.render(i+1, x, y, w, h))
		x, rowH = x+w, max(rowH, h)
	}
	return map[string]any{
		"annotations":   map[string]any{"list": annotations()},
		"description":   b.description,
		"editable":      true,
		"graphTooltip":  1,
		"links":         []any{map[string]any{"asDropdown": true, "keepTime": true, "includeVars": false, "tags": []string{"flowforge"}, "title": "FlowForge", "type": "dashboards"}},
		"panels":        panels,
		"refresh":       "30s",
		"schemaVersion": 41,
		"tags":          []string{"flowforge"},
		"templating":    map[string]any{"list": b.variables()},
		"time":          map[string]any{"from": "now-1h", "to": "now"},
		"timezone":      "browser",
		"title":         b.title,
		"uid":           b.uid,
		"version":       1,
	}
}

func (p panel) render(id, x, y, w, h int) map[string]any {
	var targets []any
	for i, qq := range p.queries {
		targets = append(targets, map[string]any{
			"datasource": Datasource, "expr": strings.ReplaceAll(qq.expr, "$sel", sel),
			"legendFormat": qq.legend, "refId": string(rune('A' + i)),
		})
	}
	options := map[string]any{
		"legend":  map[string]any{"displayMode": "list", "placement": "bottom", "showLegend": true},
		"tooltip": map[string]any{"mode": "multi", "sort": "desc"},
	}
	if p.kind == "stat" {
		options = map[string]any{
			"colorMode": "value", "graphMode": "area", "justifyMode": "auto", "textMode": "auto",
			"reduceOptions": map[string]any{"calcs": []string{"lastNotNull"}, "fields": "", "values": false},
		}
	}
	return map[string]any{
		"datasource":  Datasource,
		"fieldConfig": map[string]any{"defaults": map[string]any{"unit": p.unit}, "overrides": []any{}},
		"gridPos":     map[string]any{"h": h, "w": w, "x": x, "y": y},
		"id":          id,
		"options":     options,
		"targets":     targets,
		"title":       p.title,
		"type":        p.kind,
	}
}

// annotations marks scheduler and Raft leader changes on every dashboard.
func annotations() []any {
	builtin := map[string]any{
		"builtIn": 1, "datasource": map[string]any{"type": "grafana", "uid": "-- Grafana --"}, "enable": true,
		"hide": true, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts", "type": "dashboard",
	}
	leader := func(name, expr, color string) map[string]any {
		return map[string]any{
			"datasource": Datasource, "enable": true, "expr": expr, "iconColor": color, "name": name,
			"step": "30s", "tagKeys": "instance", "titleFormat": name,
		}
	}
	return []any{
		builtin,
		leader("Scheduler leader change", `sum by (instance) (increase(flowforge_leader_changes_total[1m])) > 0`, "orange"),
		leader("Raft leader change", `sum by (instance) (increase(flowforge_raft_leader_changes_total[1m])) > 0`, "purple"),
	}
}

func (b board) variables() []any {
	queryVar := func(name, label, query, regex string) map[string]any {
		return map[string]any{
			"allValue": ".*", "current": map[string]any{"text": []string{"All"}, "value": []string{"$__all"}},
			"datasource": Datasource, "definition": query, "hide": 0, "includeAll": true, "label": label,
			"multi": true, "name": name, "query": map[string]any{"query": query, "refId": name},
			"refresh": 2, "regex": regex, "sort": 1, "type": "query",
		}
	}
	jobRegex := ""
	if len(b.jobs) > 0 {
		jobRegex = "/^(" + strings.Join(b.jobs, "|") + ")$/"
	}
	vars := []any{
		queryVar("job", "Job", `label_values(up, job)`, jobRegex),
		queryVar("instance", "Instance", `label_values(up{job=~"$job"}, instance)`, ""),
	}
	if b.symbol { // the 10 stalest symbols, so 50 symbols do not crowd the panel
		vars = append(vars, queryVar("symbol", "Symbol (10 stalest)",
			`query_result(topk(10, flowforge_stream_freshness_seconds{symbol!="all"}))`, `/symbol="([^"]+)"/`))
	}
	return vars
}

// Exprs returns every PromQL query in a dashboard's JSON: panel targets, annotations and template
// variable queries.
func Exprs(doc []byte) ([]string, error) {
	var root any
	if err := json.NewDecoder(bytes.NewReader(doc)).Decode(&root); err != nil {
		return nil, err
	}
	var out []string
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, c := range v {
				if s, ok := c.(string); ok && (k == "expr" || k == "definition") && s != "" {
					out = append(out, s)
				}
				walk(c)
			}
		case []any:
			for _, c := range v {
				walk(c)
			}
		}
	}
	walk(root)
	return out, nil
}

// LoadRules reads a Prometheus rule file and returns its recording rules: name → expression.
func LoadRules(path string) (map[string]string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // a repository file chosen by the caller
	if err != nil {
		return nil, err
	}
	var f struct {
		Groups []struct {
			Rules []struct {
				Record string `yaml:"record"`
				Expr   string `yaml:"expr"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	rules := map[string]string{}
	for _, g := range f.Groups {
		for _, r := range g.Rules {
			if r.Record != "" {
				rules[r.Record] = r.Expr
			}
		}
	}
	return rules, nil
}
