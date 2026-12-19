// event-generator writes a clean, ordered stream of command lifecycle events to Kafka.
// Same -seed always produces the same events (useful for replay tests).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/domain"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
)

var commandTypes = []domain.CommandType{
	domain.CommandStartClimate,
	domain.CommandStopClimate,
	domain.CommandStartCharging,
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	brokers := flag.String("brokers", "localhost:9092", "comma separated Kafka brokers")
	topic := flag.String("topic", "command-events", "Kafka topic")
	cars := flag.Int("cars", 20, "number of cars")
	commands := flag.Int("commands", 1000, "number of commands")
	seed := flag.Int64("seed", 42, "random seed")
	flag.Parse()

	evs := generate(*cars, *commands, *seed)

	w := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(*brokers, ",")...),
		Topic:        *topic,
		Balancer:     &kafka.Hash{}, // same key -> same partition
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 20 * time.Millisecond,
	}
	defer w.Close()

	msgs := make([]kafka.Message, 0, len(evs))
	for _, e := range evs {
		b, err := json.Marshal(e)
		if err != nil {
			return err
		}
		msgs = append(msgs, kafka.Message{Key: []byte(e.CommandID), Value: b})
	}
	if err := w.WriteMessages(context.Background(), msgs...); err != nil {
		return err
	}
	fmt.Printf("sent %d events for %d commands (seed %d)\n", len(evs), *commands, *seed)
	return nil
}

func generate(cars, commands int, seed int64) []events.Event {
	r := rand.New(rand.NewSource(seed))
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var out []events.Event
	tick := 0

	pending, published, sent := domain.CommandStatusPending, domain.CommandStatusPublished, domain.CommandStatusSent
	acked, failed, dead := domain.CommandStatusAcknowledged, domain.CommandStatusFailed, domain.CommandStatusDead

	for i := 1; i <= commands; i++ {
		commandID := fmt.Sprintf("CMD-%05d", i)
		carID := fmt.Sprintf("CAR-%03d", r.Intn(cars)+1)
		cmdType := commandTypes[r.Intn(len(commandTypes))]

		var path []domain.CommandStatus
		switch p := r.Float64(); {
		case p < 0.80: // happy path
			path = []domain.CommandStatus{pending, published, sent, acked}
		case p < 0.95: // one retry, then ok
			path = []domain.CommandStatus{pending, published, sent, failed, sent, acked}
		default: // retries exhausted
			path = []domain.CommandStatus{pending, published, sent, failed, sent, failed, sent, failed, dead}
		}

		attempt := 0
		for v, status := range path {
			if status == sent {
				attempt++
			}
			tick++
			out = append(out, events.Event{
				EventID:    fmt.Sprintf("%s-v%d", commandID, v+1),
				CommandID:  commandID,
				CarID:      carID,
				Type:       string(cmdType),
				Status:     string(status),
				Version:    int64(v + 1),
				Attempt:    attempt,
				OccurredAt: base.Add(time.Duration(tick) * time.Second),
			})
		}
	}
	return out
}
