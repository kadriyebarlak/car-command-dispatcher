package neo4jsink

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/eventgen"
)

// BenchmarkWriteBatch measures how fast WriteBatch is for different batch sizes.
// It writes the same events each time, starting from an empty test graph.
func BenchmarkWriteBatch(b *testing.B) {
	password := os.Getenv("NEO4J_PASSWORD")
	if password == "" {
		b.Skip("NEO4J_PASSWORD is not set; skipping Neo4j benchmark")
	}
	ctx := context.Background()

	w, err := New(ctx, envOr("NEO4J_URI", "bolt://localhost:7687"), envOr("NEO4J_USER", "neo4j"), password)
	if err != nil {
		b.Fatalf("connect to Neo4j: %v", err)
	}
	b.Cleanup(func() { _ = w.Close(context.Background()) })
	if err := w.EnsureSchema(ctx); err != nil {
		b.Fatalf("ensure schema: %v", err)
	}

	const prefix = "TEST-BENCH-"
	clean := func() {
		_, err := w.run(ctx, "MATCH (n) WHERE n.id STARTS WITH $prefix DETACH DELETE n",
			map[string]any{"prefix": prefix})
		if err != nil {
			b.Fatalf("clean benchmark data: %v", err)
		}
	}
	clean()
	b.Cleanup(clean)

	evs := eventgen.Generate(prefix, 20, 1000, 1)
	// Shuffle: in a real stream, events of different commands are mixed.
	// Without this, one batch holds all events of the same command, and
	// Reduce makes the batch much smaller than it looks.
	evs = eventgen.Reorder(evs, 1.0, len(evs), 1)
	b.Logf("events per run: %d", len(evs))

	for _, size := range []int{1, 10, 100, 500, 1000} {
		b.Run(fmt.Sprintf("batch=%d", size), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				clean() // every run starts from an empty graph; this is not timed
				b.StartTimer()
				for start := 0; start < len(evs); start += size {
					end := min(start+size, len(evs))
					if err := w.WriteBatch(ctx, evs[start:end]); err != nil {
						b.Fatalf("write batch: %v", err)
					}
				}
			}
			perRun := b.Elapsed().Seconds() / float64(b.N)
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(perRun*1000, "ms/run")
			b.ReportMetric(float64(len(evs))/perRun, "events/s")
			//b.ReportMetric(float64(len(evs)*b.N)/b.Elapsed().Seconds(), "events/s")
		})
	}
}
