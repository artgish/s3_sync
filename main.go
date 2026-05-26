package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	configPath := flag.String("config", "", "path to YAML config file (required)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if *configPath == "" {
		logger.Error("missing required flag: -config")
		flag.Usage()
		os.Exit(2)
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		logger.Error("load config", "err", err)
		os.Exit(1)
	}
	logger.Info("config loaded",
		"inventory_file", cfg.InventoryFile,
		"workers", cfg.Workers,
		"source_bucket", cfg.Source.Bucket,
		"destination_bucket", cfg.Destination.Bucket,
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srcClient, err := buildS3Client(ctx, cfg.Source.Region, cfg.Source.Endpoint, cfg.Source.Auth)
	if err != nil {
		logger.Error("build source client", "err", err)
		os.Exit(1)
	}
	dstClient, err := buildS3Client(ctx, cfg.Destination.Region, cfg.Destination.Endpoint, cfg.Destination.Auth)
	if err != nil {
		logger.Error("build destination client", "err", err)
		os.Exit(1)
	}

	syncer := NewSyncer(cfg, srcClient, dstClient, logger)
	if err := syncer.Run(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Warn("sync interrupted — partial inventory/error files were flushed")
			os.Exit(130)
		}
		logger.Error("sync finished with errors", "err", err)
		os.Exit(1)
	}
	logger.Info("sync completed successfully")
}
