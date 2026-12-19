// Package neo4jsink writes command events into Neo4j as a graph projection.
package neo4jsink

import (
	"context"
	"fmt"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"

	"github.com/kadriyebarlak/car-command-dispatcher/internal/events"
)

// upsertQuery writes a whole batch in one transaction.
// A command's state changes only if the event is NEWER than the stored version.
// Same version (duplicate) or older version -> nothing changes.
const upsertQuery = `
UNWIND $rows AS row
MERGE (car:Car {id: row.carId})
MERGE (c:Command {id: row.commandId})
  ON CREATE SET c.version = -1
MERGE (car)-[:RECEIVED]->(c)
WITH c, row
WHERE row.version > c.version
SET c.type = row.type,
    c.status = row.status,
    c.version = row.version,
    c.attempt = row.attempt,
    c.updatedAt = row.occurredAt
`

var schemaStatements = []string{
	"CREATE CONSTRAINT car_id IF NOT EXISTS FOR (c:Car) REQUIRE c.id IS UNIQUE",
	"CREATE CONSTRAINT command_id IF NOT EXISTS FOR (c:Command) REQUIRE c.id IS UNIQUE",
}

type Writer struct {
	driver   neo4j.Driver
	database string
}

func New(ctx context.Context, uri, user, password string) (*Writer, error) {
	driver, err := neo4j.NewDriver(uri, neo4j.BasicAuth(user, password, ""))
	if err != nil {
		return nil, fmt.Errorf("create driver: %w", err)
	}
	if err := driver.VerifyConnectivity(ctx); err != nil {
		_ = driver.Close(ctx)
		return nil, fmt.Errorf("verify connectivity: %w", err)
	}
	return &Writer{driver: driver, database: "neo4j"}, nil
}

func (w *Writer) Close(ctx context.Context) error {
	return w.driver.Close(ctx)
}

// EnsureSchema creates uniqueness constraints (they also create indexes).
func (w *Writer) EnsureSchema(ctx context.Context) error {
	for _, stmt := range schemaStatements {
		if _, err := w.run(ctx, stmt, nil); err != nil {
			return fmt.Errorf("ensure schema: %w", err)
		}
	}
	return nil
}

// WriteBatch writes a batch of events. It is safe to call again with the same events.
func (w *Writer) WriteBatch(ctx context.Context, evs []events.Event) error {
	latest := Reduce(evs)
	if len(latest) == 0 {
		return nil
	}
	rows := make([]any, 0, len(latest))
	for _, e := range latest {
		rows = append(rows, map[string]any{
			"commandId":  e.CommandID,
			"carId":      e.CarID,
			"type":       e.Type,
			"status":     e.Status,
			"version":    e.Version,
			"attempt":    int64(e.Attempt),
			"occurredAt": e.OccurredAt.UTC().Format(time.RFC3339),
		})
	}
	if _, err := w.run(ctx, upsertQuery, map[string]any{"rows": rows}); err != nil {
		return fmt.Errorf("write batch: %w", err)
	}
	return nil
}

// Reduce keeps only the highest-version event of each command inside one batch.
// Why: if one batch holds version 3 and then version 2 of the same command,
// the query could apply them in the wrong order. Reducing first removes that risk.
func Reduce(evs []events.Event) []events.Event {
	index := make(map[string]int, len(evs))
	out := make([]events.Event, 0, len(evs))
	for _, e := range evs {
		i, seen := index[e.CommandID]
		if !seen {
			index[e.CommandID] = len(out)
			out = append(out, e)
			continue
		}
		if e.Version > out[i].Version {
			out[i] = e
		}
	}
	return out
}

func (w *Writer) run(ctx context.Context, query string, params map[string]any) (*neo4j.EagerResult, error) {
	return neo4j.ExecuteQuery(ctx, w.driver, query, params,
		neo4j.EagerResultTransformer,
		neo4j.ExecuteQueryWithDatabase(w.database))
}
