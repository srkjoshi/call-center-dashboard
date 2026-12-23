// Command server runs the call-center webhook ingest service and dashboard.
// It only wires the internal packages together; behaviour lives there.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"callcenter/internal/api"
	"callcenter/internal/auth"
	"callcenter/internal/config"
	"callcenter/internal/ingest"
	"callcenter/internal/live"
	"callcenter/internal/obs"
	"callcenter/internal/projection"
	"callcenter/internal/store"
	"callcenter/internal/store/postgres"
	"callcenter/web"
)

const (
	sweepEvery      = time.Second
	sweepOlderThan  = 2 * time.Second
	sweepLimit      = 500
	shardBuffer     = 1024
	hubCoalesce     = 200 * time.Millisecond
	connectTimeout  = 60 * time.Second // a cold (e.g. Neon free tier) database can take a while to wake
	shutdownTimeout = 10 * time.Second
	drainTimeout    = 10 * time.Second
)

func main() {
	os.Exit(run())
}

// run starts the service and blocks until SIGINT/SIGTERM. It returns the
// process exit code: 0 after a clean shutdown, 1 if startup failed.
func run() int {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		obs.NewLogger(os.Stdout, slog.LevelInfo).Error("invalid configuration", "err", err)
		return 1
	}
	log := obs.NewLogger(os.Stdout, cfg.LogLevel)
	metrics := obs.NewMetrics()

	authn, err := auth.FromConfig(cfg.AuthMode, cfg.Secrets, cfg.Tokens)
	if err != nil {
		log.Error("invalid authentication configuration", "err", err)
		return 1
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := postgres.Open(sigCtx, cfg.DatabaseURL, postgres.WithLogger(log),
		postgres.WithConnectTimeout(connectTimeout))
	if err != nil {
		log.Error("database unavailable", "err", err)
		return 1
	}
	// db is closed explicitly at the end, and only once every worker using it
	// has stopped: pgxpool's Close waits for connections still in use.

	// Workers stop in stages on shutdown, each with its own context, so every
	// stage still feeds the next while it drains: the batcher's final commit
	// is routed, and the router's drain is projected and notified.
	ingestCtx, stopIngest := context.WithCancel(context.Background())
	projCtx, stopProj := context.WithCancel(context.Background())
	bgCtx, stopBg := context.WithCancel(context.Background())
	defer stopIngest()
	defer stopProj()
	defer stopBg()

	hub := live.NewHub(live.StoreLoader(db.RunState, time.Now), hubCoalesce, metrics, log)
	// This instance's hub is notified in-process, so the dashboard updates
	// even if LISTEN never delivers (e.g. through a transaction pooler);
	// NOTIFY still reaches other instances.
	projector := projection.NewProjector(db, store.MultiNotifier(store.NotifierFunc(hub.NotifyCtx), db), metrics, log)
	router := projection.NewRouter(cfg.Shards, shardBuffer, projector, metrics, log)
	batcher := ingest.NewBatcher(db, ingest.BatcherOptions{
		MaxBatch:  cfg.BatchMax,
		MaxWait:   cfg.BatchWait,
		QueueSize: cfg.QueueSize,
	}, metrics, log, router.RouteAll)
	sweeper := projection.NewSweeper(db, router, sweepEvery, sweepOlderThan, sweepLimit, log)

	var handlerOpts []ingest.Option
	if strings.Contains(cfg.AuthMode, "token") {
		handlerOpts = append(handlerOpts, ingest.WithWWWAuthenticate("Bearer"))
	}
	webhook := ingest.NewHandler(authn, batcher, cfg.AckTimeout, metrics, log, handlerOpts...)

	// Bind before starting anything, so "server started" means reachable and
	// a taken port fails fast.
	ln, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(cfg.Port)))
	if err != nil {
		log.Error("http listen failed", "port", cfg.Port, "err", err)
		db.Close()
		return 1
	}

	var ingestWG, projWG, bgWG sync.WaitGroup
	ingestWG.Go(func() { batcher.Run(ingestCtx) })
	projWG.Go(func() { router.Run(projCtx) })
	bgWG.Go(func() { sweeper.Run(bgCtx) })
	bgWG.Go(func() { hub.Run(bgCtx) })
	bgWG.Go(func() { _ = db.Listen(bgCtx, hub.Notify) })

	// Shutdown doesn't cancel active requests, so SSE streams are ended
	// explicitly; webhook requests are left to finish their acks.
	streamsDone := make(chan struct{})
	srv := &http.Server{
		Handler: api.NewRouter(api.Deps{
			Store:             db,
			Webhook:           webhook,
			Hub:               hub,
			Metrics:           metrics,
			Log:               log,
			DashboardToken:    cfg.DashboardToken,
			SLAAlertThreshold: cfg.SLAAlertThreshold,
			Static:            web.FS,
			StreamShutdown:    streamsDone,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		IdleTimeout:       60 * time.Second,
		// No WriteTimeout: it would cut SSE streams.
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	srv.RegisterOnShutdown(func() { close(streamsDone) })

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("server started", "port", cfg.Port, "env", cfg.Env, "auth_mode", cfg.AuthMode,
		"dashboard_protected", cfg.DashboardToken != "")

	code := 0
	select {
	case <-sigCtx.Done():
		log.Info("shutdown requested")
	case err := <-serveErr:
		log.Error("http server failed", "err", err)
		code = 1
	}
	stop() // a second signal now kills the process the default way

	shutCtx, cancelShut := context.WithTimeout(context.Background(), shutdownTimeout)
	if err := srv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Warn("http shutdown incomplete", "err", err)
	}
	cancelShut()

	deadline := time.After(drainTimeout)
	stages := []struct {
		name   string
		cancel context.CancelFunc
		wg     *sync.WaitGroup
	}{
		{"batcher", stopIngest, &ingestWG},
		{"projectors", stopProj, &projWG},
		{"background", stopBg, &bgWG},
	}
	drained := true
	for i, s := range stages {
		s.cancel()
		if !waitFor(s.wg, deadline) {
			log.Warn("shutdown drain timed out; unprocessed events are swept on next start",
				"stage", s.name, "budget", drainTimeout)
			for _, rest := range stages[i+1:] {
				rest.cancel()
			}
			drained = false
			break
		}
	}
	if drained {
		db.Close()
	} else {
		// A worker still holds a connection, and Close would wait for it.
		log.Warn("database pool close skipped: workers still running")
	}
	log.Info("shutdown complete")
	return code
}

// waitFor waits for wg or until deadline fires, reporting whether wg finished.
func waitFor(wg *sync.WaitGroup, deadline <-chan time.Time) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-deadline:
		return false
	}
}
