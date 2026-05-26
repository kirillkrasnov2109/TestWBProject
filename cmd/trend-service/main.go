package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/app"
	"github.com/kirillkrasnov2109/TestWBProject/internal/config"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic("failed to initialise logger: " + err.Error())
	}
	defer logger.Sync() //nolint:errcheck

	cfg := config.Load()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	a := app.New(cfg, logger)
	if err = a.Run(ctx); err != nil {
		logger.Fatal("application exited with error", zap.Error(err))
	}
}
