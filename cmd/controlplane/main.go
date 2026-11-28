package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/TzimmesTeam/control-plane/internal/app"
	"github.com/TzimmesTeam/control-plane/internal/config"
)

func main() {
	cfg := config.MustLoad()

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	application, err := app.New(stopCtx, cfg, log)
	if err != nil {
		log.Error("failed to init app", slog.Any("error", err))
		os.Exit(1)
	}

	log.Info("application initialized")

	if err := application.Run(stopCtx); err != nil {
		log.Error("application run failed", slog.Any("error", err))
		os.Exit(1)
	}

	log.Info("application stopped")
}
