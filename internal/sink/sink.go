package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
)

// BatchWriter is what the sink needs from the database side.
// neo4jsink.Writer already has this method, so it fits without changes.
type BatchWriter interface {
	WriteBatch(ctx context.Context, evs []events.Event) error
}

type Config struct {
	Brokers   []string
	Topic     string
	Group     string
	BatchSize int
	BatchWait time.Duration

	// AfterWrite is called after the database write and BEFORE the offset commit.
	// It is nil in production. Tests use it to simulate a crash:
	// if it returns an error, the sink stops without committing.
	AfterWrite func(ctx context.Context, evs []events.Event) error
}

type Sink struct {
	cfg    Config
	reader *kafka.Reader
	writer BatchWriter
}

func New(cfg Config, w BatchWriter) *Sink {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		Topic:       cfg.Topic,
		GroupID:     cfg.Group,
		StartOffset: kafka.FirstOffset, // used only when the group has no saved offset
	})
	return &Sink{cfg: cfg, reader: r, writer: w}
}

func (s *Sink) Close() error { return s.reader.Close() }

// Run reads, writes and commits until ctx is cancelled or an error happens.
func (s *Sink) Run(ctx context.Context) error {
	for {
		msgs, err := s.collect(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil // normal shutdown
			}
			return fmt.Errorf("fetch: %w", err)
		}
		if err := s.process(msgs); err != nil {
			return err
		}
	}
}

// collect waits for the first message, then fills the batch
// until BatchSize messages or BatchWait time.
func (s *Sink) collect(ctx context.Context) ([]kafka.Message, error) {
	first, err := s.reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}
	batch := []kafka.Message{first}

	waitCtx, cancel := context.WithTimeout(ctx, s.cfg.BatchWait)
	defer cancel()
	for len(batch) < s.cfg.BatchSize {
		m, err := s.reader.FetchMessage(waitCtx)
		if err != nil {
			break // timeout or shutdown: send what we have
		}
		batch = append(batch, m)
	}
	return batch, nil
}

// process: (1) write to Neo4j, (2) hook, (3) commit the offset. In this order.
// Skipped (bad) messages are committed together with the batch, so one bad
// message cannot block the partition forever. Without a DLQ they are only
// visible in the log and in the topic, until the retention time ends.
func (s *Sink) process(msgs []kafka.Message) error {
	evs := make([]events.Event, 0, len(msgs))
	for _, m := range msgs {
		var e events.Event
		if err := json.Unmarshal(m.Value, &e); err != nil {
			// TODO(DLQ): send this message to a dead-letter topic (for example
			// "<topic>.dlq"), with the error in a header, before it is committed.
			// Today we only log it.
			slog.Warn("skipping message: not valid JSON",
				"partition", m.Partition, "offset", m.Offset, "error", err)
			continue
		}
		if err := e.Validate(); err != nil {
			// TODO(DLQ): same as above.
			slog.Warn("skipping message: not a valid event",
				"partition", m.Partition, "offset", m.Offset, "error", err)
			continue
		}
		evs = append(evs, e)
	}

	// Separate context: a shutdown signal must not cancel a write that is running.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if len(evs) > 0 {
		if err := s.writer.WriteBatch(ctx, evs); err != nil {
			return fmt.Errorf("write batch: %w", err)
		}
	}
	if s.cfg.AfterWrite != nil {
		if err := s.cfg.AfterWrite(ctx, evs); err != nil {
			return err // no commit: Kafka will send this batch again
		}
	}
	if err := s.reader.CommitMessages(ctx, msgs...); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	return nil
}
