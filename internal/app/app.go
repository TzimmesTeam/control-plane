package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

	httpapp "github.com/TzimmesTeam/control-plane/internal/app/http"
	broker "github.com/TzimmesTeam/control-plane/internal/brokers/nats"
	"github.com/TzimmesTeam/control-plane/internal/config"
	"github.com/TzimmesTeam/control-plane/internal/curves"
	"github.com/TzimmesTeam/control-plane/internal/http/runs"
	"github.com/TzimmesTeam/control-plane/internal/report"
	"github.com/TzimmesTeam/control-plane/internal/repository/postgres"
	"github.com/TzimmesTeam/control-plane/internal/service"
	"github.com/TzimmesTeam/control-plane/internal/snapshotgrpc"
	"github.com/TzimmesTeam/control-plane/internal/storage/s3"
)

type App struct {
	reporter *report.Reporter
	rpc      *grpc.Server
	address  string
	http     *httpapp.App
	repo     *postgres.Repository
	broker   *broker.Broker
	service  *service.Service
	shutdown time.Duration
	stop     chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once
}

func New(ctx context.Context, cfg *config.Config, log *slog.Logger) (*App, error) {
	if cfg.S3.CuratedBucket == "" {
		return nil, fmt.Errorf("curated bucket is required")
	}
	curveClient, err := curves.New(cfg.Curves.BaseURL, cfg.Curves.Path, cfg.Curves.APIKey)
	if err != nil {
		return nil, err
	}
	repo, err := postgres.New(ctx, cfg.Database.DSN)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = repo.Close()
		}
	}()
	if schemaErr := repo.CheckSchema(ctx); schemaErr != nil {
		return nil, schemaErr
	}
	store, err := s3.New(&s3.Config{
		WorkerSlots:    cfg.Run.WorkerSlots,
		Endpoint:       cfg.S3.Endpoint,
		Region:         cfg.S3.Region,
		AccessKey:      cfg.S3.AccessKey,
		SecretKey:      cfg.S3.SecretKey,
		UseSSL:         cfg.S3.UseSSL,
		CuratedBucket:  cfg.S3.CuratedBucket,
		PreparedPrefix: cfg.S3.PreparedPrefix,
		PreparedKey:    cfg.S3.PreparedKey,
	})
	if err != nil {
		return nil, err
	}
	messaging, err := broker.New(ctx, cfg.NATS.URL, cfg.NATS.Stream, cfg.NATS.Prefix, log)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !success {
			messaging.Close()
		}
	}()
	if cfg.Native && cfg.ReportBucket == "" {
		return nil, errors.New("native S3 requires a report bucket")
	}
	reader := &report.Reporter{Repo: repo, Store: store, Log: log, Analytics: cfg.Analytics, Password: cfg.AnalyticsPassword}
	svc, err := service.NewService(log, repo, store, curveClient, messaging, &service.Settings{
		Native: cfg.Native, Verify: reader.Verify,
		ReportBucket: cfg.ReportBucket,
		BatchSize:    cfg.Run.BatchSize,
		MaxBatches:   cfg.Run.MaxBatches,
		MaxAttempts:  cfg.Run.MaxAttempts,
		LeaseTTL:     cfg.Run.LeaseTTL, QueueTTL: cfg.Run.QueueTTL,
		ScanInterval:       cfg.Run.ScanInterval,
		PublishTimeout:     cfg.Run.PublishTimeout,
		DefaultPortfolioID: cfg.Run.DefaultPortfolioID,
	})
	if err != nil {
		return nil, err
	}
	handler := runs.NewHandler(log, svc)
	var reporter *report.Reporter
	if cfg.ReportBucket != "" {
		if cfg.Analytics != "" && cfg.AnalyticsPassword == "" {
			return nil, errors.New("analytics password required")
		}
		reporter = reader
		handler.Reports = reporter
	}
	server := httpapp.New(log, cfg.HTTP, handler, map[string]httpapp.ReadinessCheck{"postgres": repo.Ping, "nats": messaging.Ping})
	success = true
	return &App{reporter: reporter, rpc: snapshotgrpc.New(svc, log), address: cfg.GRPCAddress, http: server, repo: repo, broker: messaging, service: svc, shutdown: cfg.HTTP.ShutdownTimeout, stop: make(chan struct{}), stopped: make(chan struct{})}, nil
}
func (a *App) Run(ctx context.Context) (runErr error) {
	defer close(a.stopped)
	defer func() { runErr = errors.Join(runErr, a.repo.Close()) }()
	defer a.broker.Close()
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", a.address)
	if err != nil {
		return fmt.Errorf("gRPC listen: %w", err)
	}
	defer func() { _ = listener.Close() }()
	bg, cancel := context.WithCancel(ctx)
	defer cancel()
	consumerCtx, cancelConsumers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelConsumers()
	if err := a.broker.Start(ctx, consumerCtx, a.service); err != nil {
		cancelConsumers()
		stopCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), a.shutdown)
		defer stop()
		return errors.Join(err, a.broker.Stop(stopCtx))
	}
	var wg sync.WaitGroup
	if a.reporter != nil {
		wg.Go(func() { a.reporter.Run(bg) })
		if a.reporter.Analytics != "" {
			wg.Go(func() { a.reporter.Import(bg) })
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.service.Run(bg)
	}()
	serverErr := make(chan error, 1)
	go func() { serverErr <- a.http.Run() }()
	rpcErr := make(chan error, 1)
	go func() { rpcErr <- a.rpc.Serve(listener) }()
	var result error
	select {
	case <-ctx.Done():
	case <-a.stop:
	case result = <-serverErr:
	case result = <-rpcErr:
	}
	shutdownCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), a.shutdown)
	defer stop()
	cancel()
	httpStopped := make(chan error, 1)
	go func() { httpStopped <- a.http.Stop(shutdownCtx) }()
	drained := make(chan struct{})
	go func() { a.rpc.GracefulStop(); close(drained) }()
	select {
	case <-drained:
	case <-shutdownCtx.Done():
		a.rpc.Stop()
		<-drained
	}
	brokerErr := a.broker.Stop(shutdownCtx)
	cancelConsumers()
	httpErr := <-httpStopped
	wg.Wait()
	if result != nil {
		result = fmt.Errorf("serve: %w", result)
	}
	return errors.Join(result, httpErr, brokerErr)
}

func (a *App) Stop(ctx context.Context) error {
	a.stopOnce.Do(func() { close(a.stop) })
	select {
	case <-a.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
