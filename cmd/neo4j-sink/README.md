# kafka-neo4j-sink

A small Go connector that reads command events from Kafka and keeps a graph in
Neo4j: `(Car)-[:RECEIVED]->(Command)`. Each `Command` node holds its latest status.

The graph is not the point. The point is a connector that **stays correct when the
stream is bad**: duplicate events, late events, broken messages, a crash between
the write and the offset commit, and a full replay.

> Neo4j already has an official Kafka connector. This project is not a replacement.
> I built it to learn the problems such a connector has to solve, and to test them.

```
event-generator --> Kafka (command-events) --> neo4j-sink --> Neo4j
 (simulated)        key = commandId            validate, batch,   (Car)-[:RECEIVED]->(Command)
                                               version-guarded UNWIND
```

The dispatcher in this repo is not changed. The sink has its own event generator.
In a full system the source of truth would be Postgres plus the Kafka log, and the
graph would be a read model that we can throw away and rebuild.

## The core idea: one rule

Every event carries a `version` that grows per command. A write changes a command
only if the event is newer:

```cypher
UNWIND $rows AS row
MERGE (car:Car {id: row.carId})
MERGE (c:Command {id: row.commandId})
  ON CREATE SET c.version = -1
MERGE (car)-[:RECEIVED]->(c)
WITH c, row
WHERE row.version > c.version
SET c.type = row.type, c.status = row.status, c.version = row.version,
    c.attempt = row.attempt, c.updatedAt = row.occurredAt
```

- `MERGE` on unique constraints (`Car.id`, `Command.id`) makes the write idempotent.
- A duplicate has an equal version and an old event has a lower one. Both change
  nothing. So duplicates, late events and replays use the **same** comparison.
- Before each write, `Reduce` keeps the newest event of each command inside the
  batch, so the result never depends on the row order in one query.

Kafka keeps the order inside a partition (the key is `commandId`), but order can
still break: a replay, more partitions later, or a snapshot loaded before the
stream. The rule does not depend on order.

## How a batch is handled

1. Read messages. A batch is sent at 500 messages or after 500 ms.
2. Skip messages that are not valid JSON or not valid events.
3. Write the batch with one query (`ExecuteQuery`, a managed transaction that
   retries transient errors).
4. Commit the Kafka offsets **after** the write succeeded.

If the process crashes between steps 3 and 4, Kafka sends the batch again, and the
version rule makes that safe. This is at-least-once delivery with idempotent writes.

## Code map

| Path | What is there |
|---|---|
| [`cmd/neo4j-sink/`](.) | Startup and settings only |
| [`internal/sink/`](../../internal/sink) | The loop: read, validate, write, commit. The `AfterWrite` hook is here |
| [`internal/neo4jsink/`](../../internal/neo4jsink) | The Neo4j writer (Cypher and `Reduce`), the integration tests, the crash test and the benchmark |
| [`internal/events/`](../../internal/events) | The `Event` type and `Validate` |
| [`internal/eventgen/`](../../internal/eventgen) | The event generator: lifecycles, duplicates, late events, bad messages |
| [`cmd/event-generator/`](../event-generator) | Command-line tool that sends events to Kafka |
| [`cmd/neo4j-hello/`](../neo4j-hello) | A small first example of the Neo4j Go driver |

## Run it

```bash
make docker-up                          # Kafka and Postgres
export NEO4J_PASSWORD='your-password'
make neo4j-up                           # Neo4j
make topic-events                       # create the command-events topic
make generator-run                      # send events
make sink-run                           # read from Kafka, write to Neo4j
```
Neo4j needs some seconds to start. Wait until `make neo4j-logs` shows `Started.`
before you run the sink.
Look at the graph in Neo4j Browser (http://localhost:7474):

```cypher
MATCH (c:Command) RETURN c.status AS status, count(*) AS n
```

Replay all events with a new consumer group: `make sink-replay`.

Settings are environment variables: `KAFKA_BROKERS`, `KAFKA_TOPIC`, `KAFKA_GROUP`,
`BATCH_SIZE` (500), `BATCH_WAIT` (500ms), `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD`.

## Proof

```bash
export NEO4J_PASSWORD='your-password'
go test ./... -count=1
```

The tests use a real Neo4j. Test data has ids that start with `TEST-`, and the tests
delete it, so real data is never touched. A test that needs Neo4j or Kafka is
skipped when it is not available. A `SKIP` is not a pass.

| Test | What it checks |
|---|---|
| Reduce | The newest event of each command is kept |
| Delivery order | Clean, duplicates, late events, full reverse order, one big batch, and a mix: the final graph is always the same |
| Replay | Writing the whole log again on top of the graph changes nothing |
| Validation | Real bad messages (`{}`, empty `commandId`) are rejected |
| Crash recovery | Real Kafka and Neo4j. The sink crashes after the write and before the offset commit. After a restart with the same consumer group, the committed batch is not delivered again, the uncommitted batch is, and the final graph is correct |

The crash test uses a hook (`AfterWrite`) that runs after the write and before the
commit. It is `nil` in production.

**A bug found by a chaos run, not by the tests:** `{}` and a message with an empty
`commandId` are valid JSON. They passed the parser and created a node with an empty
id. All my tests used valid events. I added `Event.Validate` and a test with the
real payloads.

## Benchmark

`ms/run` is the time in milliseconds to write all 4540 events once. The events are shuffled.

```
go test ./internal/neo4jsink -run '^$' -bench BenchmarkWriteBatch -benchtime=2x -count=1 -v
BenchmarkWriteBatch
    bench_test.go:46: events per run: 4540
BenchmarkWriteBatch/batch=1
BenchmarkWriteBatch/batch=1-8                  2               449.9 events/s        10092 ms/run
BenchmarkWriteBatch/batch=10
BenchmarkWriteBatch/batch=10-8                 2              3005 events/s           1511 ms/run
BenchmarkWriteBatch/batch=100
BenchmarkWriteBatch/batch=100-8                2             16393 events/s            276.9 ms/run
BenchmarkWriteBatch/batch=500
BenchmarkWriteBatch/batch=500-8                2             34219 events/s            132.7 ms/run
BenchmarkWriteBatch/batch=1000
BenchmarkWriteBatch/batch=1000-8               2             63068 events/s             71.99 ms/run
```

Every write has a fixed cost (network and transaction), so one event per write is
very slow. Bigger batches are much faster. In the run above, batch 1000 is about 140
times faster than batch 1. From batch 100 to 500 it is about 2.1 times faster, and
from 500 to 1000 about 1.8 times.

The default is `BATCH_SIZE=500`. I chose it before I ran this benchmark. The numbers
show that 1000 is faster, so 500 is not the fastest. I kept 500 because a bigger
batch uses more memory and means more work to repeat after a crash. I did not test
batches bigger than 1000, and I did not tune the default.

These numbers come from one laptop (Intel i7) and Neo4j in Docker. The table is one
run. Each batch size is measured twice per run (`-benchtime=2x`), and I ran the whole
benchmark many times. The results changed from run to run, by up to about 50% for
the same setup, so they show the shape, not the exact speed. The ratios above would
be a little different in another run. Part of the gain in big batches comes from
`Reduce`: it merges events of the same command inside a batch, so fewer rows are
written.

## What is not built, and why

- **Dead-letter topic.** Bad messages are logged and skipped. The place for a DLQ is
  marked `TODO(DLQ)` in `internal/sink/sink.go`. It is a well-known pattern.
- **Concurrent writers.** Not built and not measured. Today the sink reads, writes
  and commits in one loop. Several workers would send several transactions to Neo4j
  at the same time, and that is where lock conflicts start: a transaction that
  creates a relationship locks both end nodes, and all commands of one car point to
  the same `Car` node. If the workers are split by `commandId`, they fight over the
  same `Car` nodes and can deadlock. I would split by `carId`, so one worker owns a
  `Car` node, and commit the offsets only after all workers finish. The Neo4j
  ingestion guide describes the same problem and a similar fix (partition the data
  by the key of the dense node) for CSV import:
  [Transactional and concurrent Cypher ingestion](https://neo4j.com/docs/data-ingestion-guide/best-practices/transactional-and-concurrent-cypher-ingestion/).
  My case is different: the batches are built in the client, not with
  `CALL { } IN CONCURRENT TRANSACTIONS`. The driver retries transient errors such as
  deadlocks, but it is better not to create them.
- **Supervision.** If a write still fails after the driver retries, the sink stops.
  In production, something like Docker, Kubernetes or systemd must restart it. A
  restart is safe: the sink continues from the last committed offset.
- **Outbox.** The dispatcher does not publish these events yet. It would need an
  outbox so a database update and a Kafka message cannot get out of sync.
- **History.** A `Command` node holds only the latest status. Older statuses stay
  in Kafka. `Attempt` nodes would keep them in the graph.
- **Snapshot, then stream.** Kafka keeps events only for a limited time. A new graph
  could start from a snapshot of Postgres and then read the stream from a point
  before the snapshot. Some events are then seen twice, and the version rule ignores
  them. This needs Postgres to store the same version. Not built.
- **Why a graph?** Today the graph shows nothing that Postgres cannot show. A graph
  helps when paths have different lengths (for example, fleets inside fleets). The
  value of this project is the reliable connector.

More on the design: [Neo4j sink concepts](../../docs/neo4j-sink-concepts.md).