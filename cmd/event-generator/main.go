// event-generator writes command lifecycle events to Kafka.
// By default the stream is clean. Flags can damage it on purpose.
// The same -seed always produces the same events.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/eventgen"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	brokers := flag.String("brokers", "localhost:9092", "comma separated Kafka brokers")
	topic := flag.String("topic", "command-events", "Kafka topic")
	prefix := flag.String("prefix", "", "prefix for car and command ids")
	cars := flag.Int("cars", 20, "number of cars")
	commands := flag.Int("commands", 1000, "number of commands")
	seed := flag.Int64("seed", 42, "random seed (same seed = same events)")
	dupRate := flag.Float64("dup-rate", 0, "share of events that are sent twice (0.2 = 20%)")
	reorderRate := flag.Float64("reorder-rate", 0, "share of events that arrive late (0.3 = 30%)")
	reorderShift := flag.Int("reorder-shift", 20, "how many places a late event can move")
	poison := flag.Int("poison", 0, "number of bad messages to add")
	flag.Parse()

	clean := eventgen.Generate(*prefix, *cars, *commands, *seed)
	evs := eventgen.Duplicate(clean, *dupRate, *seed+1)
	evs = eventgen.Reorder(evs, *reorderRate, *reorderShift, *seed+2)

	msgs := make([]kafka.Message, 0, len(evs)+*poison)
	for _, e := range evs {
		b, err := json.Marshal(e)
		if err != nil {
			return err
		}
		msgs = append(msgs, kafka.Message{Key: []byte(e.CommandID), Value: b})
	}
	bad := eventgen.PoisonPayloads()
	for i := 0; i < *poison; i++ {
		msgs = append(msgs, kafka.Message{
			Key:   []byte(fmt.Sprintf("poison-%d", i)),
			Value: bad[i%len(bad)],
		})
	}

	w := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(*brokers, ",")...),
		Topic:        *topic,
		Balancer:     &kafka.Hash{}, // same key -> same partition
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 20 * time.Millisecond,
	}
	defer w.Close()

	if err := w.WriteMessages(context.Background(), msgs...); err != nil {
		return err
	}

	fmt.Printf("sent %d messages: %d clean events, %d extra (duplicates), %d bad\n",
		len(msgs), len(clean), len(evs)-len(clean), *poison)
	fmt.Printf("expected graph: %d commands\n", len(eventgen.Latest(clean)))
	printExpectedStatuses(clean)
	return nil
}

func printExpectedStatuses(clean []events.Event) {
	counts := map[string]int{}
	for _, e := range eventgen.Latest(clean) {
		counts[e.Status]++
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("  %s: %d\n", k, counts[k])
	}
}
