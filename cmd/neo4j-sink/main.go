package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/neo4jsink"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/sink"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		slog.Error("sink stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	password := os.Getenv("NEO4J_PASSWORD")
	if password == "" {
		slog.Error("NEO4J_PASSWORD is required")
		os.Exit(1)
	}

	batchSize, err := strconv.Atoi(env("BATCH_SIZE", "500"))
	if err != nil {
		return err
	}
	batchWait, err := time.ParseDuration(env("BATCH_WAIT", "500ms"))
	if err != nil {
		return err
	}

	w, err := neo4jsink.New(ctx,
		env("NEO4J_URI", "bolt://localhost:7687"),
		env("NEO4J_USER", "neo4j"),
		password)
	if err != nil {
		return err
	}
	defer w.Close(context.Background())

	if err := w.EnsureSchema(ctx); err != nil {
		return err
	}

	s := sink.New(sink.Config{
		Brokers:   strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		Topic:     env("KAFKA_TOPIC", "command-events"),
		Group:     env("KAFKA_GROUP", "neo4j-sink"),
		BatchSize: batchSize,
		BatchWait: batchWait,
	}, w)
	defer s.Close()

	slog.Info("sink started")
	return s.Run(ctx)
}
