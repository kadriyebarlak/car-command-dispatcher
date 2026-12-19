# Neo4j sink: concepts

These notes go with the Neo4j sink (`cmd/neo4j-sink`). I wrote them while building it.

The sink reads command events from Kafka and keeps a graph in Neo4j:
`(Car)-[:RECEIVED]->(Command)`. Each command node keeps its latest status.

## Concept 1: Why a graph projection?

- **Source of truth:** the place we trust when two copies disagree. Here it is
  Postgres (the official command state) and the Kafka event log.
- **Read model:** a copy of the data, shaped to answer other questions.
  Nobody writes to it directly. If it breaks, we delete it and build it again.
  The graph is a read model.
- **Postgres** is good for: "What is the status of this command?"
- **Neo4j** is good when questions involve navigating relationships between
  connected entities. This becomes especially valuable when paths can have
  different lengths or when we need to explore several types of relationships.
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

## What is not built yet

- Bad messages are skipped and logged. A dead-letter topic is planned.
- The dispatcher does not publish these events yet. It would need an outbox
  so that a database update and a Kafka message cannot get out of sync.
- Several workers, `Attempt` nodes, tests for out-of-order events and crashes,
  and a benchmark are planned.