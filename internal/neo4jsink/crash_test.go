package neo4jsink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/eventgen"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/sink"
)

var errSimulatedCrash = errors.New("simulated crash between write and commit")

// recordingWriter remembers which events were written through it.
type recordingWriter struct {
	inner *Writer
	mu    sync.Mutex
	ids   map[string]bool
}

func (r *recordingWriter) WriteBatch(ctx context.Context, evs []events.Event) error {
	if err := r.inner.WriteBatch(ctx, evs); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range evs {
		r.ids[e.EventID] = true
	}
	return nil
}

func createTopic(t *testing.T, broker, topic string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		t.Skipf("Kafka is not reachable at %s: %v", broker, err)
	}
	defer conn.Close()
	err = conn.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 3, ReplicationFactor: 1})
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	t.Cleanup(func() {
		c, err := kafka.Dial("tcp", broker)
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.DeleteTopics(topic)
	})
}

// produce writes events (key = commandId, like the real producer) and extra raw messages.
func produce(t *testing.T, broker, topic string, evs []events.Event, raw ...[]byte) {
	t.Helper()
	w := &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	var msgs []kafka.Message
	for _, e := range evs {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		msgs = append(msgs, kafka.Message{Key: []byte(e.CommandID), Value: b})
	}
	for _, r := range raw {
		msgs = append(msgs, kafka.Message{Value: r})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.WriteMessages(ctx, msgs...); err != nil {
		t.Fatalf("write to Kafka: %v", err)
	}
}

func sameSnapshot(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// If the sink crashes after the Neo4j write and before the offset commit,
// a restart with the same group must give the correct graph.
func TestCrashBetweenWriteAndCommit(t *testing.T) {
	w := testWriter(t)
	const prefix = "TEST-CRASH-"
	broker := envOr("KAFKA_BROKERS", "localhost:9092")
	unique := fmt.Sprint(time.Now().UnixNano())
	topic := "test-crash-" + unique
	group := "test-crash-group-" + unique

	clean := eventgen.Generate(prefix, 5, 60, 7)
	stream := eventgen.Reorder(clean, 0.3, 20, 7) // late events, but no duplicates
	want := expected(clean)
	resetData(t, w, prefix)

	createTopic(t, broker, topic)
	produce(t, broker, topic, stream,
		[]byte("{}"), []byte("this is not json"), []byte(`{"commandId":"","carId":"CAR-001"}`))

	// ---- Phase 1: the sink crashes while handling the 2nd batch ----
	calls := 0
	var batch1, batch2 []events.Event
	crashing := sink.New(sink.Config{
		Brokers:   []string{broker},
		Topic:     topic,
		Group:     group,
		BatchSize: 20,
		BatchWait: 200 * time.Millisecond,
		AfterWrite: func(_ context.Context, evs []events.Event) error {
			calls++
			switch calls {
			case 1:
				batch1 = append([]events.Event(nil), evs...) // written and committed
			case 2:
				batch2 = append([]events.Event(nil), evs...) // written, NOT committed
				return errSimulatedCrash
			}
			return nil
		},
	}, w)

	ctx1, cancel1 := context.WithTimeout(context.Background(), 60*time.Second)
	err := crashing.Run(ctx1)
	cancel1()
	_ = crashing.Close()

	if !errors.Is(err, errSimulatedCrash) {
		t.Fatalf("expected the simulated crash, got: %v", err)
	}
	if len(batch1) == 0 || len(batch2) == 0 {
		t.Fatalf("test setup problem: batch1=%d batch2=%d events", len(batch1), len(batch2))
	}
	afterCrash := snapshot(t, w, prefix)
	t.Logf("after the crash the graph has %d of %d commands", len(afterCrash), len(want))

	// ---- Phase 2: restart with the SAME group ----
	rec := &recordingWriter{inner: w, ids: map[string]bool{}}
	restarted := sink.New(sink.Config{
		Brokers:   []string{broker},
		Topic:     topic,
		Group:     group,
		BatchSize: 20,
		BatchWait: 200 * time.Millisecond,
	}, rec)

	ctx2, cancel2 := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- restarted.Run(ctx2) }()

	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		if sameSnapshot(snapshot(t, w, prefix), want) {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	cancel2()
	if err := <-done; err != nil {
		t.Fatalf("restarted sink returned an error: %v", err)
	}
	_ = restarted.Close()

	// ---- Checks ----
	assertSame(t, snapshot(t, w, prefix), want)

	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, e := range batch1 {
		if rec.ids[e.EventID] {
			t.Errorf("event %s was committed before the crash, but was delivered again", e.EventID)
		}
	}
	for _, e := range batch2 {
		if !rec.ids[e.EventID] {
			t.Errorf("event %s was not committed before the crash, but was not delivered again", e.EventID)
		}
	}
}
