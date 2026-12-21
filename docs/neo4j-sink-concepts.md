# Neo4j sink: concepts

These notes go with the Neo4j sink (`cmd/neo4j-sink`). I wrote them while building it.

For how to run it, the tests and the benchmark, see the
[README](../cmd/neo4j-sink/README.md). This page explains the ideas behind the design.

The sink reads command events from Kafka and keeps a graph in Neo4j:
`(Car)-[:RECEIVED]->(Command)`. Each command node keeps its latest status.

## How to run

Start the services (Kafka and Postgres come from the main compose file):

    make docker-up
    export NEO4J_PASSWORD='your-password'
    make neo4j-up

Create the topic, send events, and start the sink:

    make topic-events      # creates the command-events topic (3 partitions)
    make generator-run     # sends clean events to Kafka
    make sink-run          # reads from Kafka and writes to Neo4j

Check the graph in Neo4j Browser (http://localhost:7474):

    MATCH (c:Command) RETURN c.status AS status, count(*) AS n

Stop everything: `make neo4j-stop` (keeps data) or `make neo4j-down` (deletes data).

## Concept 1: Why a graph projection?

- **Source of truth:** the place we trust when two copies disagree. Here it is
  Postgres (the official command state) and the Kafka event log.
- **Read model:** a copy of the data, shaped to answer other questions.
  Nobody writes to it directly. If it breaks, we delete it and build it again.
  The graph is a read model.
- **Postgres** is good for: "What is the status of this command?"
- **Neo4j** is good for questions that follow connections between things.
  It helps most when the path can have different lengths (for example, a fleet
  inside a fleet) or when we need to follow several kinds of connections.
  Example (not built in this project): fleets can be inside other fleets.
  "Which software versions run on cars with DEAD commands anywhere under the EU fleet?"
  - In SQL we need a recursive query to walk the fleet tree:
    ```sql
    WITH RECURSIVE fleet_tree AS (
      SELECT id FROM fleets WHERE name = 'EU'
      UNION ALL
      SELECT f.id FROM fleets f JOIN fleet_tree t ON f.parent_id = t.id
    )
    SELECT c.sw_version, COUNT(DISTINCT c.id) AS cars
    FROM fleet_tree ft
    JOIN cars c ON c.fleet_id = ft.id
    JOIN commands cmd ON cmd.car_id = c.id
    WHERE cmd.status = 'DEAD'
    GROUP BY c.sw_version
    ORDER BY cars DESC;
    ```
  - In Cypher the same path is one pattern. `*0..` means "any number of steps":
    ```cypher
    MATCH (:Fleet {name:'EU'})<-[:PART_OF*0..]-(:Fleet)<-[:IN_FLEET]-(car:Car)
          -[:RECEIVED]->(:Command {status:'DEAD'})
    RETURN car.swVersion AS version, count(DISTINCT car) AS cars
    ORDER BY cars DESC
    ```
  - For simple data (car -> command) SQL is just as easy. The graph helps when the
    number of hops is not fixed.
- **Honest note:** today the graph shows nothing that Postgres cannot show.
  Its value grows when we add more connections (model, region, fleet).
  The main goal of this project is to show a reliable Kafka-to-Neo4j connector.

**Key point:** The graph is a copy for reading. We can rebuild it, so it is safe
to throw away.

**Command vs event:** `car-commands` carries commands ("do this").
`command-events` carries events ("this happened"). They are two topics with two meanings.

## Concept 2: Idempotent writes (MERGE and constraints)

- Kafka can deliver a message more than once (at-least-once delivery).
- `CREATE` would make a new node each time. `MERGE` finds the node first and
  creates it only if it does not exist.
- `MERGE` alone does not guarantee uniqueness, so we add uniqueness constraints
  on `Car.id` and `Command.id`. A constraint also creates an index, so lookups are fast.

**Key point:** Writing the same event twice must give the same graph.

## Concept 3: Ordering with a version number

- Every event has a `version` that grows for each command (1, 2, 3, ...).
- The sink changes a command only if `event.version > stored.version`.
  - Same version: it is a duplicate, so we ignore it.
  - Lower version: it is an old event, so we ignore it.
- In a real system the dispatcher must create the version, in the same
  transaction that changes the status. In this project the event generator
  simulates this.
- Before each write, `Reduce` keeps only the newest event of each command in the
  batch. So we never depend on the order of rows inside one query.
- Versions can have gaps. We only compare "newer or not". We never expect "next number".

**Key point:** One rule (compare versions) handles duplicates and old events.

## Concept 4: Batching and offset commit order

- We write many events in one query (`UNWIND`). One event per query is slow
  because every transaction has a cost.
- A batch is sent when it has 500 events or when 500 ms have passed.
  Big batches are faster but use more memory. Small batches have lower delay.
- Order of steps: (1) write to Neo4j, (2) commit the Kafka offset.
- If the program crashes between (1) and (2), Kafka sends the batch again.
  This is safe because of the version rule (Concept 3).
- If we committed first, a crash could lose events forever.

**Key point:** Commit the offset only after the write succeeded. This gives
at-least-once delivery and idempotent writes.

- Measured effect of the batch size: see the
  [benchmark](../cmd/neo4j-sink/README.md#benchmark).

## Concept 5: Replay

- Reading a message does not delete it. Kafka is an append-only log.
  Each consumer group has its own offset (a bookmark).
- A new consumer group starts from the first message (`StartOffset: FirstOffset`).
  The sink gives the same graph, because the version rule always gives
  the same result for the same events.
- Replay works only while the events are still in Kafka. By default Kafka keeps
  them for about 7 days.
- For longer history we can: keep events longer, use log compaction, or
  load a snapshot from Postgres and then continue with the stream.
  The same version rule can make this handover safe.

**Key point:** The graph is a result of the event log. Same events, same graph.

**Try it:** replay with a new consumer group. It starts from the first message:

    make sink-replay

Check the offsets of a group (current offset, end offset, lag):

    docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
      --describe --group neo4j-sink

Check how long Kafka keeps events (look for `retention.ms`):

    docker compose exec kafka kafka-configs --bootstrap-server localhost:9092 \
      --describe --entity-type topics --entity-name command-events --all | grep retention

## Concept 6: Concurrent writers (design only, not built)

- Today the sink has one loop: read, write, commit. While it waits for Neo4j, it
  does nothing else.
- A worker is a goroutine. Several workers could write parts of one batch at the
  same time. Only the write step is concurrent. Reading and committing stay in one place.
- There are two levels. In Go, the goroutines run at the same time. In Neo4j, each
  worker sends its own transaction, and Neo4j uses locks to keep them safe.
- Creating a relationship locks both end nodes. All commands of one car use the same
  `Car` node, so two workers that write commands of the same car wait for each other,
  or deadlock.
- Fix: split the batch by `carId`. One car goes to one worker, so different workers
  touch different `Car` nodes. A `Command` node belongs to one command, so there is
  no conflict there.
- Commit the offsets only after all workers succeeded. If one fails, there is no
  commit. The batch comes again, and the version rule makes the repeat safe.
- Concurrency means many tasks are in progress and can overlap while they wait.
  Parallelism means they run at the same moment on several CPU cores. Here most of
  the time is waiting for Neo4j, so overlapping helps even without more cores.
- The Neo4j ingestion guide describes the same lock problem for CSV import:
  [Transactional and concurrent Cypher ingestion](https://neo4j.com/docs/data-ingestion-guide/best-practices/transactional-and-concurrent-cypher-ingestion/).

**Key point:** More writers help only if they do not touch the same nodes.

## Tests

Run them with Neo4j up and `NEO4J_PASSWORD` set:

    go test ./internal/neo4jsink -v -count=1

The tests write to a real Neo4j. They use ids that start with `TEST-`, so they
never touch real data, and they delete their own data when they finish.

- **Reduce:** the newest event of each command is kept (no Neo4j needed).
- **Delivery order:** the same events are written in six ways: clean order,
  duplicates, late events, full reverse order, reverse order in one big batch,
  and duplicates with late events in small batches. The final graph is always the
  same: the highest-version event of each command.
- **Replay:** the whole log is written again on top of an existing graph
  (backwards, with extra copies). Nothing changes.
- **Crash recovery:** the sink crashes after the Neo4j write and before the
  offset commit (a test hook simulates this). After a restart with the same
  consumer group, the committed batch is not read again, the uncommitted batch
  is, and the final graph is correct. This test uses a real Kafka and Neo4j.

### Manual chaos check (full Kafka path)

Use a new topic and a new consumer group, so old data cannot hide a problem.

1. Create a fresh topic:

       docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 \
         --create --if-not-exists --topic command-events-chaos --partitions 3 --replication-factor 1

2. Send bad traffic: 20% duplicates, 30% late events, 5 broken messages:

       go run ./cmd/event-generator -topic command-events-chaos \
         -dup-rate 0.2 -reorder-rate 0.3 -poison 5

3. Start the sink for this topic with a new group:

       KAFKA_TOPIC=command-events-chaos KAFKA_GROUP=chaos-1 go run ./cmd/neo4j-sink

4. Check the result. The generator prints the expected status counts. Compare them:

       MATCH (c:Command) RETURN c.status AS status, count(*) AS n

   No command should be stuck in a middle status. This must return 0:

       MATCH (c:Command) WHERE NOT c.status IN ['ACKNOWLEDGED', 'DEAD']
       RETURN count(c)

## What is not built yet

- **Dead-letter topic (DLQ).** Messages that are not valid JSON, or not valid
  events, are skipped. The sink logs their partition and offset and then commits
  them, so one bad message cannot block the partition. A production system would
  send them to a separate topic, so people can check them and replay them after a
  fix. This is a well-known pattern, so I did not build it here. Without it, a
  skipped message is visible only in the log and in the original topic, until the
  retention time ends. The place for it is marked with `TODO(DLQ)` in
  `internal/sink/sink.go`.
- The dispatcher does not publish these events yet. It would need an outbox
  so that a database update and a Kafka message cannot get out of sync.
- Several workers, `Attempt` nodes and a benchmark are planned.
