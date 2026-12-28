// Command flowforge-api serves the FlowForge REST API (task 02.04).
//
// It refuses to start while the flowforge schema is behind the migrations it was built with
// (run flowforge-migrate up first), and on SIGTERM or SIGINT it stops accepting connections and
// lets in-flight requests finish for up to 30 s. Configuration: 00E §6 through internal/config.
package main

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/api/internalread"
	"github.com/daishakpatel/flowforge/internal/api/rest"
	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/api/sse"
	"github.com/daishakpatel/flowforge/internal/approvals"
	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/events"
	workerv1 "github.com/daishakpatel/flowforge/internal/gen/proto/worker/v1"
	"github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/logging"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/obs/tracing"
	"github.com/daishakpatel/flowforge/internal/persistence/migrate"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/version"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/aiinvestigation"
	"github.com/daishakpatel/flowforge/internal/workerapi"
)

// shutdownTimeout bounds the drain of in-flight requests after SIGTERM.
const shutdownTimeout = 30 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, config.Options{}, os.Stderr, (&net.ListenConfig{}).Listen)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "flowforge-api:", err)
		os.Exit(1)
	}
}

// run is main without process exit, so tests can drive it with their own environment and
// listener. It returns when ctx is cancelled and the server has drained.
func run(ctx context.Context, opts config.Options, logOut io.Writer, listen func(ctx context.Context, network, addr string) (net.Listener, error)) error {
	cfg, err := config.Load[config.API](opts)
	if err != nil {
		return err
	}
	logger := logging.New(logging.Config{
		Level: cfg.LogLevel, Format: cfg.LogFormat, Service: "flowforge-api", Version: version.Version(), Writer: logOut,
	})
	logger.Info("starting", "config", cfg.Redacted())
	authDisabled := cfg.AuthDisabled == "true"
	if authDisabled {
		logger.Warn("authentication is disabled (FF_AUTH_DISABLED=true): every request runs as the dev admin")
	}
	if err := checkSchema(ctx, cfg.PGDSN); err != nil {
		return err
	}
	reg := obs.NewRegistry()
	dbm, err := pg.NewDBMetrics(reg)
	if err != nil {
		return err
	}
	pool, err := pg.NewPool(ctx, cfg.PGDSN, dbm.Option())
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := dbm.Watch(reg, pool); err != nil {
		return err
	}

	keys := pg.APIKeyRepo{}
	generated, err := auth.Bootstrap(ctx, pool, keys, crand.Reader, cfg.Env, cfg.AdminBootstrapKey)
	if err != nil {
		return fmt.Errorf("bootstrap admin key: %w", err)
	}
	if generated != "" {
		// Written past the logger on purpose: the logger masks API keys, and this one must be
		// readable once. Dev only (auth.Bootstrap); it is not stored anywhere in clear text.
		_, _ = fmt.Fprintf(logOut, "WARN flowforge-api: no admin API key existed, generated one (dev only, shown once): %s\n", generated)
	}
	if err := auth.BootstrapAIKey(ctx, pool, keys, crand.Reader, cfg.AIBootstrapKey); err != nil { // dev/demo only (06.02)
		return fmt.Errorf("bootstrap ai-readonly key: %w", err)
	}
	authn := auth.NewStub(true)
	if !authDisabled {
		authn = auth.NewKeyAuthenticator(pool, keys, clock.Real{})
	}

	gen := ids.NewGenerator(clock.Real{}, crand.Reader)
	rec := events.NewRecorder(clock.Real{}, gen, "flowforge-api")
	defs := pg.NewDefinitionRepo(gen)
	//nolint:gosec // G404: jitter for transaction retries needs no cryptographic randomness
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0))
	txm := pg.NewTxManager(pool, clock.Real{}, rng)
	stopTracing, err := tracing.Start(ctx, tracing.Config{Endpoint: cfg.OTLPEndpoint, SampleRatio: cfg.SampleRatio(), Service: "flowforge-api", Version: version.Version()}, reg)
	if err != nil {
		return err
	}
	defer stopTracing() // flushes the last spans (08.01)
	leases, cluster, closeCoordination, err := newCoordination(cfg, reg, pool)
	if err != nil {
		return err
	}
	defer closeCoordination()
	md, closeMarketData, err := newMarketData(ctx, cfg, opts)
	if err != nil {
		return err
	}
	defer closeMarketData()
	runRepo := pg.NewRunRepo(gen, rec)
	// One LISTEN ff_events connection wakes every SSE stream (task 03.07).
	eventsWaker := workerapi.NewChannelWaker(func(ctx context.Context) (*pgx.Conn, error) {
		return pgx.Connect(ctx, cfg.PGDSN.Reveal())
	}, clock.Real{}, events.NotifyChannel)
	streams := sse.NewHub(eventsWaker, cfg.SSEMaxConnections)
	runService := &service.RunService{
		DB: pool, Tx: txm, DefRepo: defs,
		RunRepo: runRepo, Reruns: runRepo, TaskRepo: pg.NewTaskRepo(rec),
		AttemptRepo: pg.NewAttemptRepo(gen, rec), EventRepo: pg.EventRepo{},
		RunControl: pg.RunControlRepo{}, Notify: pg.SchedulerRepo{}, Clock: clock.Real{}, CancelGrace: cfg.CancelGrace,
	}
	// Task 06.06: AI reports become approval requests when their task completes (the worker API's
	// result hook) and approved ones run through the executor's allow-list.
	decisions, err := approvals.NewDecisions(reg)
	if err != nil {
		return err
	}
	backlog, err := approvals.NewBacklog(reg)
	if err != nil {
		return err
	}
	approvalSvc := &approvals.Service{
		Decisions: decisions,
		DB:        pool, Tx: txm, Repo: pg.NewApprovalRepo(gen), Events: rec, Clock: clock.Real{}, Logger: logger,
		Exec: &approvals.Executor{Runs: approvals.RunControl{Svc: runService, Defs: defs, DB: pool}, Clock: clock.Real{}},
	}
	clientTLS, err := cfg.TLS.ClientConfig() // trusts FF_TLS_CA for an https FF_AI_URL (09.01)
	if err != nil {
		return err
	}
	if tok := cfg.AIToken.Reveal(); tok != "" { // 07.03: the operator proxy takes the worker's path to the AI service
		approvalSvc.AI = &aiinvestigation.Handler{URL: cfg.AIURL, Token: tok, TLS: clientTLS}
	}
	redactor, err := internalread.NewRedactor(cfg.RedactPatterns()) // the patterns were validated by config.Load
	if err != nil {
		return err
	}
	var draining atomic.Bool // set at SIGTERM: /readyz fails before the listener closes (notReadyFirst)
	router, err := rest.NewRouter(rest.Deps{
		Workflows: &service.WorkflowService{DB: pool, DefRepo: defs},
		Runs:      runService,
		Triggers: &service.TriggerService{
			DB: pool, Triggers: pg.NewTriggerRepo(gen), DefRepo: defs, RunRepo: runRepo, Runs: runService, Clock: clock.Real{},
		},
		Auth: authn, IDs: gen, Clock: clock.Real{}, Logger: logger,
		Metrics: reg,
		DB:      pool, Tx: txm, APIKeys: keys, Audit: pg.AuditRepo{}, RateLimitRPS: float64(cfg.RateLimitRPS),
		Workers: pg.WorkerRepo{}, Logs: pg.TaskLogRepo{}, WorkerLeaseTTL: cfg.WorkerLeaseTTL,
		Events:     &sse.Handler{Hub: streams, DB: pool, Events: pg.EventRepo{}, Clock: clock.Real{}},
		Cluster:    cluster,
		MarketData: md,
		// The internal read API for the AI tools (task 06.02).
		AIReadRateLimitRPS: float64(cfg.AIReadRateLimitRPS), Redactor: redactor, DBStat: pool.Stat,
		Approvals: approvalSvc,
		Ready: func(ctx context.Context) error {
			if draining.Load() {
				return errDraining
			}
			if err := pool.Ping(ctx); err != nil {
				return err
			}
			return checkSchema(ctx, cfg.PGDSN)
		},
	})
	if err != nil {
		return err
	}

	grpcSrv, waker, err := newWorkerServer(reg, authn, gen, logger, pool, txm, rec, leases, approvalSvc, cfg)
	if err != nil {
		return err
	}
	gln, err := listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.GRPCAddr, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The background loops outlive SIGTERM until both servers drained (09.04): long polls and
	// event streams still served during the shutdown delay keep getting their wake-ups.
	bgCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackground()
	grpcDone, wakerDone := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(wakerDone)
		var wg sync.WaitGroup
		// Both return nil once bgCtx is done; they log their own reconnects.
		wg.Go(func() { _ = waker.Run(bgCtx) })
		wg.Go(func() { _ = eventsWaker.Run(bgCtx) })
		wg.Go(func() { finishInvestigations(bgCtx, approvalSvc, logger) })
		wg.Go(func() { watchApprovals(bgCtx, approvalSvc, backlog, logger) })
		wg.Wait()
	}()
	go func() {
		err := grpcSrv.Serve(gln)
		cancel() // a dead gRPC listener takes the HTTP server down too
		grpcDone <- err
	}()
	logger.Info("grpc listening", "addr", gln.Addr().String())

	ln, err := listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	restTLS, err := cfg.TLS.ServerConfig(false)
	if err != nil {
		return err
	}
	if restTLS != nil { // REST over TLS (09.01); browsers and the AI service need no client certificate
		ln = tls.NewListener(ln, restTLS)
	}
	srv := &http.Server{
		Handler:           obs.WithPprof(router, cfg.Pprof == "true"), // 09.03 profiling, never in prod
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       rest.RequestTimeout,
		WriteTimeout:      rest.RequestTimeout + 5*time.Second,
		IdleTimeout:       60 * time.Second,
	}
	srv.RegisterOnShutdown(streams.Close) // Shutdown does not cancel open event streams; Close ends them
	logger.Info("listening", "addr", ln.Addr().String())
	serveCtx, stopServing := notReadyFirst(ctx, &draining, cfg.ShutdownDelay)
	defer stopServing()
	err = serve(serveCtx, srv, ln, shutdownTimeout)
	stopGRPC(grpcSrv, shutdownTimeout)
	if gerr := <-grpcDone; gerr != nil && err == nil {
		err = fmt.Errorf("grpc server: %w", gerr)
	}
	stopBackground()
	<-wakerDone
	logger.Info("stopped", logging.Err(err))
	return err
}

// errDraining is /readyz's answer once shutdown started (09.04).
var errDraining = errors.New("shutting down")

// notReadyFirst returns the context serve runs under: it ends delay after ctx does, and in
// between draining is set, so /readyz answers 503 while requests are still served and a load
// balancer moves traffic away before the listener closes (NFR-REL-02). With delay 0 it ends
// with ctx. The caller calls the CancelFunc, which also ends the helper goroutine.
func notReadyFirst(ctx context.Context, draining *atomic.Bool, delay time.Duration) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	go func() {
		select {
		case <-ctx.Done():
		case <-out.Done():
			return
		}
		draining.Store(true)
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-out.Done():
		}
		cancel()
	}()
	return out, cancel
}

// serve runs srv on ln until ctx is done, then shuts it down gracefully: no new connections,
// in-flight requests get up to drain to finish.
func serve(ctx context.Context, srv *http.Server, ln net.Listener, drain time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), drain)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	return nil
}

// checkSchema fails unless the flowforge schema is at least the newest embedded migration;
// services never migrate themselves (task 02.01 handoff).
// finishInvestigations stores the operator-requested investigations the AI service has finished,
// with their approval requests, every 5 s until ctx is done (07.03): they appear in the inbox
// without anyone opening the report. Every API replica runs it; FinishInvestigation stores each once.
func finishInvestigations(ctx context.Context, svc *approvals.Service, logger *slog.Logger) {
	if svc.AI == nil {
		return
	}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := svc.FinishPending(ctx); err != nil && ctx.Err() == nil {
				logger.WarnContext(ctx, "finishing AI investigations failed", "error", err)
			}
		}
	}
}

// watchApprovals refreshes the approval backlog gauges every 15 s, the scrape interval (08.03,
// ApprovalsPendingTooLong). A failed read is logged and the gauges keep their last values.
func watchApprovals(ctx context.Context, svc *approvals.Service, b *approvals.Backlog, logger *slog.Logger) {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		if err := svc.ObserveBacklog(ctx, b); err != nil && ctx.Err() == nil {
			logger.WarnContext(ctx, "reading the approval backlog failed", logging.Err(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func checkSchema(ctx context.Context, dsn config.Secret) error {
	return migrate.RequireLatest(ctx, dsn.Reveal(), migrate.Flowforge)
}

// newWorkerServer builds the worker gRPC server (task 03.01): interceptors, the 4 MiB message cap,
// WorkerService with the default seams, the lease provider FF_COORDINATION selects (04.07), and
// the LISTEN waker on its own connection.
func newWorkerServer(reg *obs.Registry, authn auth.Authenticator, gen ids.Generator, logger *slog.Logger,
	pool *pgxpool.Pool, txm *pg.TxManager, rec *events.Recorder, leases workerapi.LeaseProvider, results workerapi.ResultHook,
	cfg config.API) (*grpc.Server, *workerapi.Waker, error) {
	ic, err := workerapi.NewInterceptors(reg, authn, gen, logger, clock.Real{})
	if err != nil {
		return nil, nil, err
	}
	stale, err := reg.Counter(prometheus.CounterOpts{
		Name: "flowforge_stale_attempt_rejections_total", Help: "Worker reports refused for a stale fencing token.",
	})
	if err != nil {
		return nil, nil, fmt.Errorf("register stale attempt metric: %w", err)
	}
	waker := workerapi.NewWaker(func(ctx context.Context) (*pgx.Conn, error) {
		return pgx.Connect(ctx, cfg.PGDSN.Reveal())
	}, clock.Real{})
	tasks := pg.NewTaskRepo(rec)
	svc := &workerapi.Service{
		DB: pool, Tx: txm, Tasks: tasks, Attempts: pg.NewAttemptRepo(gen, rec), Workers: pg.WorkerRepo{},
		Logs: pg.TaskLogRepo{}, Outcomes: retryHandler(tasks, gen, rec), Cancels: workerapi.RunCancelSource{DB: pool, Runs: pg.RunControlRepo{}},
		Leases: leases, Events: rec,
		Waker: waker, Wake: pg.SchedulerRepo{}, Results: results, Clock: clock.Real{}, LeaseTTL: cfg.WorkerLeaseTTL,
		HeartbeatInterval: cfg.WorkerHeartbeat, StaleRejections: stale.WithLabelValues(),
	}
	grpcTLS, err := cfg.TLS.ServerConfig(true)
	if err != nil {
		return nil, nil, err
	}
	var secure grpc.ServerOption = grpc.EmptyServerOption{}
	if grpcTLS != nil { // worker API: TLS, with client certificates when FF_TLS_CLIENT_AUTH=require (09.01)
		secure = grpc.Creds(credentials.NewTLS(grpcTLS))
	}
	srv := grpc.NewServer(secure,
		grpc.MaxRecvMsgSize(maxGRPCMessage), grpc.MaxSendMsgSize(maxGRPCMessage),
		grpc.ChainUnaryInterceptor(ic.Unary), grpc.ChainStreamInterceptor(ic.Stream),
		tracing.GRPCServerOption(), // continues the worker's attempt trace (08.01)
	)
	workerv1.RegisterWorkerServiceServer(srv, svc)
	return srv, waker, nil
}

// retryHandler is the default OutcomeHandler from 03.04: retries per the task's retry_policy,
// with its own jitter source.
func retryHandler(tasks *pg.TaskRepo, gen ids.Generator, rec *events.Recorder) *workerapi.RetryOutcomeHandler {
	//nolint:gosec // G404: retry jitter needs no cryptographic randomness
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	return workerapi.NewRetryOutcomeHandler(tasks, pg.NewRunRepo(gen, rec), clock.Real{}, rng)
}

// maxGRPCMessage caps worker messages (task 03.01 §5).
const maxGRPCMessage = 4 << 20

// stopGRPC drains the gRPC server (long polls end within their wait), forcing it after drain.
func stopGRPC(srv *grpc.Server, drain time.Duration) {
	done := make(chan struct{})
	go func() { srv.GracefulStop(); close(done) }()
	t := time.NewTimer(drain)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		srv.Stop()
		<-done
	}
}
