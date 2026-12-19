// neo4j-sink reads command events from Kafka and keeps a graph projection in Neo4j.
// Rule: Kafka offsets are committed only AFTER Neo4j accepted the batch.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/neo4jsink"
)

type config struct {
	brokers   string
	topic     string
	group     string
	neo4jURI  string
	neo4jUser string
	neo4jPass string
	batchSize int
	maxWait   time.Duration
}

func loadConfig() config {
	wait, err := time.ParseDuration(env("BATCH_WAIT", "500ms"))
	if err != nil {
		wait = 500 * time.Millisecond
	}
	size, err := strconv.Atoi(env("BATCH_SIZE", "500"))
	if err != nil || size < 1 {
		size = 500
	}
	return config{
		brokers:   env("KAFKA_BROKERS", "localhost:9092"),
		topic:     env("KAFKA_TOPIC", "command-events"),
		group:     env("KAFKA_GROUP", "neo4j-sink"),
		neo4jURI:  env("NEO4J_URI", "bolt://localhost:7687"),
		neo4jUser: env("NEO4J_USER", "neo4j"),
		neo4jPass: os.Getenv("NEO4J_PASSWORD"),
		batchSize: size,
		maxWait:   wait,
	}
}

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
		slog.Error("sink stopped with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg := loadConfig()
	if cfg.neo4jPass == "" {
		return errors.New("NEO4J_PASSWORD is not set")
	}

	w, err := neo4jsink.New(ctx, cfg.neo4jURI, cfg.neo4jUser, cfg.neo4jPass)
	if err != nil {
		return err
	}
	defer w.Close(context.Background())

	if err := w.EnsureSchema(ctx); err != nil {
		return err
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     strings.Split(cfg.brokers, ","),
		GroupID:     cfg.group,
		Topic:       cfg.topic,
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset, // a NEW group starts from the beginning
	})
	defer reader.Close()

	slog.Info("sink started", "topic", cfg.topic, "group", cfg.group,
		"batchSize", cfg.batchSize, "maxWait", cfg.maxWait.String())

	for {
		msgs, err := collect(ctx, reader, cfg.batchSize, cfg.maxWait)
		if err != nil {
			if ctx.Err() != nil {
				slog.Info("shutting down")
				return nil
			}
			return fmt.Errorf("collect: %w", err)
		}
		if err := process(w, reader, msgs); err != nil {
			return err
		}
	}
}

// collect blocks until one message arrives, then keeps adding messages
// until the batch is full or maxWait has passed.
func collect(ctx context.Context, r *kafka.Reader, max int, wait time.Duration) ([]kafka.Message, error) {
	first, err := r.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}
	msgs := []kafka.Message{first}

	batchCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	for len(msgs) < max {
		m, err := r.FetchMessage(batchCtx)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break
			}
			return nil, err
		}
		msgs = append(msgs, m)
	}
	return msgs, nil
}

func process(w *neo4jsink.Writer, reader *kafka.Reader, msgs []kafka.Message) error {
	evs := make([]events.Event, 0, len(msgs))
	for _, m := range msgs {
		var e events.Event
		if err := json.Unmarshal(m.Value, &e); err != nil || e.CommandID == "" || e.CarID == "" {
			// Today: log and skip. Tomorrow: send to a dead-letter topic.
			slog.Warn("skipping bad message", "partition", m.Partition, "offset", m.Offset, "error", err)
			continue
		}
		evs = append(evs, e)
	}

	// Own context: a Ctrl+C must not cancel a batch that is half done.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := time.Now()
	if err := w.WriteBatch(ctx, evs); err != nil {
		return err // offsets NOT committed -> Kafka will deliver again
	}
	if err := reader.CommitMessages(ctx, msgs...); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	slog.Info("batch written", "messages", len(msgs), "events", len(evs),
		"tookMs", time.Since(start).Milliseconds())
	return nil
}
