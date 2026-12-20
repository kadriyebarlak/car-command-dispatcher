package neo4jsink

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/eventgen"
	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
)

// ---------- helpers ----------

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// testWriter connects to a real Neo4j. Without NEO4J_PASSWORD the test is skipped.
func testWriter(t *testing.T) *Writer {
	t.Helper()
	password := os.Getenv("NEO4J_PASSWORD")
	if password == "" {
		t.Skip("NEO4J_PASSWORD is not set; skipping Neo4j integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	w, err := New(ctx, envOr("NEO4J_URI", "bolt://localhost:7687"), envOr("NEO4J_USER", "neo4j"), password)
	if err != nil {
		t.Fatalf("connect to Neo4j: %v", err)
	}
	if err := w.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	t.Cleanup(func() { _ = w.Close(context.Background()) })
	return w
}

// resetData removes test data now and again when the test ends.
// It only touches nodes whose id starts with the given prefix.
func resetData(t *testing.T, w *Writer, prefix string) {
	t.Helper()
	deleteByPrefix(t, w, prefix)
	t.Cleanup(func() { deleteByPrefix(t, w, prefix) })
}

func deleteByPrefix(t *testing.T, w *Writer, prefix string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := w.run(ctx, "MATCH (n) WHERE n.id STARTS WITH $prefix DETACH DELETE n",
		map[string]any{"prefix": prefix})
	if err != nil {
		t.Errorf("clean test data: %v", err)
	}
}

// writeAll writes events in batches, like the sink does.
func writeAll(t *testing.T, w *Writer, evs []events.Event, batchSize int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for start := 0; start < len(evs); start += batchSize {
		end := min(start+batchSize, len(evs))
		if err := w.WriteBatch(ctx, evs[start:end]); err != nil {
			t.Fatalf("write batch: %v", err)
		}
	}
}

// snapshot reads the graph: command id -> "car|status|version|attempt".
func snapshot(t *testing.T, w *Writer, prefix string) map[string]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := w.run(ctx, `
MATCH (car:Car)-[:RECEIVED]->(c:Command)
WHERE c.id STARTS WITH $prefix
RETURN c.id AS id, car.id AS car, c.status AS status, c.version AS version, c.attempt AS attempt`,
		map[string]any{"prefix": prefix})
	if err != nil {
		t.Fatalf("read graph: %v", err)
	}
	out := make(map[string]string, len(res.Records))
	for _, rec := range res.Records {
		id, _ := rec.Get("id")
		car, _ := rec.Get("car")
		status, _ := rec.Get("status")
		version, _ := rec.Get("version")
		attempt, _ := rec.Get("attempt")
		out[fmt.Sprint(id)] = fmt.Sprintf("%v|%v|%v|%v", car, status, version, attempt)
	}
	return out
}

// expected is the right answer: the highest-version event of each command.
func expected(evs []events.Event) map[string]string {
	out := map[string]string{}
	for id, e := range eventgen.Latest(evs) {
		out[id] = fmt.Sprintf("%s|%s|%d|%d", e.CarID, e.Status, e.Version, e.Attempt)
	}
	return out
}

func assertSame(t *testing.T, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("number of commands: got %d, want %d", len(got), len(want))
	}
	shown := 0
	for id, wantRow := range want {
		if gotRow := got[id]; gotRow != wantRow {
			t.Errorf("%s: got %q, want %q", id, gotRow, wantRow)
			if shown++; shown >= 5 {
				t.Fatalf("too many differences, stopping")
			}
		}
	}
}

func reversed(evs []events.Event) []events.Event {
	out := make([]events.Event, len(evs))
	for i, e := range evs {
		out[len(evs)-1-i] = e
	}
	return out
}

// ---------- tests ----------

// No Neo4j needed: Reduce keeps the newest event of each command.
func TestReduceKeepsHighestVersion(t *testing.T) {
	evs := []events.Event{
		{CommandID: "A", Version: 3},
		{CommandID: "A", Version: 2},
		{CommandID: "B", Version: 1},
		{CommandID: "A", Version: 4},
		{CommandID: "B", Version: 5},
	}
	got := Reduce(evs)
	if len(got) != 2 {
		t.Fatalf("got %d events, want 2", len(got))
	}
	for _, e := range got {
		want := map[string]int64{"A": 4, "B": 5}[e.CommandID]
		if e.Version != want {
			t.Errorf("command %s: got version %d, want %d", e.CommandID, e.Version, want)
		}
	}
}

// The final graph must be the same however the events arrive.
func TestFinalStateDoesNotDependOnDeliveryOrder(t *testing.T) {
	w := testWriter(t)
	const prefix = "TEST-ORDER-"

	clean := eventgen.Generate(prefix, 5, 60, 1)
	want := expected(clean)

	cases := []struct {
		name      string
		evs       []events.Event
		batchSize int
	}{
		{"clean order", clean, 17},
		{"duplicates", eventgen.Duplicate(clean, 0.5, 1), 17},
		{"late events", eventgen.Reorder(clean, 0.5, 30, 2), 17},
		{"everything in reverse order", reversed(clean), 17},
		{"reverse order in one big batch", reversed(clean), len(clean)},
		{"duplicates and late events, small batches",
			eventgen.Reorder(eventgen.Duplicate(clean, 0.3, 3), 0.5, 30, 4), 5},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetData(t, w, prefix)
			writeAll(t, w, tc.evs, tc.batchSize)
			assertSame(t, snapshot(t, w, prefix), want)
		})
	}
}

// Replaying the whole log on top of an existing graph must change nothing.
func TestReplayOnTopOfExistingGraph(t *testing.T) {
	w := testWriter(t)
	const prefix = "TEST-REPLAY-"

	clean := eventgen.Generate(prefix, 5, 60, 2)
	want := expected(clean)
	resetData(t, w, prefix)

	writeAll(t, w, clean, 20)
	first := snapshot(t, w, prefix)
	assertSame(t, first, want)

	// Replay everything again: backwards and with extra copies.
	writeAll(t, w, eventgen.Duplicate(reversed(clean), 0.3, 5), 20)
	assertSame(t, snapshot(t, w, prefix), first)
}
