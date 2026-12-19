.PHONY: run build check \
	kafka-topic \
	migrate-up migrate-down migrate-status \
	docker-up docker-down docker-stop \
	prometheus-up prometheus-down prometheus-logs \
	jaeger-up jaeger-down jaeger-logs \
	monitoring-up

DB_URL := postgres://notify:notify@localhost:5432/car_commands?sslmode=disable

run:
	go run ./cmd/server

build:
	go build -o bin/server ./cmd/server

check:
	go build ./...

kafka-topic:
	docker-compose exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--create --if-not-exists \
		--topic car-commands \
		--partitions 1 --replication-factor 1

migrate-up:
	goose -dir migrations postgres "$(DB_URL)" up

migrate-down:
	goose -dir migrations postgres "$(DB_URL)" down

migrate-status:
	goose -dir migrations postgres "$(DB_URL)" status

docker-up:
	docker-compose up -d postgres kafka

docker-stop:
	docker-compose stop postgres kafka

docker-down:
	docker-compose down

prometheus-up:
	docker-compose up -d prometheus

prometheus-down:
	docker-compose stop prometheus

prometheus-logs:
	docker-compose logs -f prometheus

jaeger-up:
	docker-compose up -d jaeger

jaeger-down:
	docker-compose stop jaeger

jaeger-logs:
	docker-compose logs -f jaeger

monitoring-up:
	docker-compose up -d prometheus jaeger

monitoring-down:
	docker-compose stop prometheus jaeger

# --- Neo4j sink ---
.PHONY: neo4j-up neo4j-stop neo4j-down neo4j-logs topic-events generator-run sink-run sink-replay

neo4j-up:
	@test -n "$$NEO4J_PASSWORD" || (echo "NEO4J_PASSWORD is not set"; exit 1)
	docker compose -f docker-compose.neo4j.yml up -d

neo4j-stop:
	docker compose -f docker-compose.neo4j.yml stop

neo4j-down:
	docker compose -f docker-compose.neo4j.yml down

neo4j-logs:
	docker compose -f docker-compose.neo4j.yml logs -f neo4j

topic-events:
	docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic command-events --partitions 3 --replication-factor 1

generator-run:
	go run ./cmd/event-generator

sink-run:
	go run ./cmd/neo4j-sink

sink-replay:
	KAFKA_GROUP=replay-$$(date +%s) go run ./cmd/neo4j-sink