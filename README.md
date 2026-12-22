# ChangeStream

[![CI](https://github.com/jayahareeswarreddy/ChangeStream/actions/workflows/ci.yml/badge.svg)](https://github.com/jayahareeswarreddy/ChangeStream/actions/workflows/ci.yml)

**Change a row in PostgreSQL and watch it reach a separate read model through Debezium and Kafka, with replay-safe processing and a dead-letter queue for bad events.**

Everything runs locally with Docker Compose, and a dashboard lets you drive the pipeline from the browser: insert, update and delete orders, stop the consumer to watch Kafka lag build, or send a deliberately malformed event.

**What it guarantees** (replay, deletes and dead-lettering are covered by the integration tests):

- **Idempotent replay.** Each event is applied and recorded in one transaction, keyed on `(topic, partition, offset)`. If Kafka redelivers a record, the read model is not changed twice.
- **Poison messages don't block the stream.** Malformed or unsupported events go to a dead-letter table and the offset is committed. A database outage is retried instead.
- **Deletes handled correctly.** Debezium's delete event is applied and its follow-up tombstone is a no-op.
- **At-least-once delivery.** It does not claim distributed exactly-once processing.

**Stack:** PostgreSQL (WAL, `pgoutput`) → Debezium → Kafka → Python consumer → PostgreSQL read model → FastAPI + dashboard.

> Educational single-node demo, not a production deployment. Sample credentials, open ports and one Kafka broker are for a local machine only. See [Current scope and limitations](#current-scope-and-limitations).

## Demo

Because ChangeStream is a multi-service stack (PostgreSQL, Kafka, Kafka Connect/Debezium, a consumer, and the API), it runs locally with Docker Compose rather than on a hosted URL. The dashboard below drives the real pipeline — inserts, updates, deletes, and a deliberately malformed event — with no terminal required.

![Drive the pipeline and the dead-letter queue](docs/dashboard-deadletter.png)

The control panel writes to the source database; the dead-letter queue catches poison messages instead of blocking the stream.

![Recent CDC events with Kafka offsets](docs/dashboard-events.png)

The event log shows each operation with its Kafka offset. Offsets skip the quarantined messages (they are committed but never applied to the read model), which is the visible signature of at-least-once delivery with dead-letter handling.

## Architecture

```text
PostgreSQL source (source_db)
    │ logical replication · pgoutput
    ▼
Debezium PostgreSQL connector (Kafka Connect)
    │ topic: cdc.public.orders
    ▼
Kafka
    │ manual offset commit after DB transaction
    ▼
Python consumer ──► PostgreSQL read model (read_model)
                         │
                         └── FastAPI ──► dashboard
                              ├── current orders
                              ├── processed event log
                              ├── live consumer lag + heartbeat
                              └── dead-letter records
```

The PostgreSQL connector uses the built-in `pgoutput` logical decoding plugin. The publication is created by the source database init script; the connector is configured not to create or alter it. Kafka Connect runs with single-broker internal-topic replication factors for this local Compose setup.

## Requirements

- Docker Desktop with Docker Compose v2
- Python 3.10+ on the host for the standard-library connector registration script

## Start the demo

From this directory, copy the example environment file and start the services:

```powershell
Copy-Item .env.example .env
docker compose up --build -d
```

Register or update the Debezium connector. This script waits for Kafka Connect to become ready and can be run again safely:

```powershell
python scripts/register_connector.py
```

Confirm the connector is running:

```powershell
curl.exe http://localhost:8083/connectors/changestream-orders/status
```

Open the dashboard at <http://localhost:8010>. Select **How it works** for a dedicated guide to the architecture, startup, database changes, Kafka inspection, event operations, and cleanup. The API is available at <http://localhost:8010/docs>. The pipeline diagram reads live health from PostgreSQL, Kafka, the Debezium connector, the consumer, and the read model. Select **Inspect connector** under Debezium to see Kafka Connect's connector and task state.

The first connector start takes a snapshot of the seeded `public.orders` table. Snapshot records use Debezium's read operation (`r`); later database inserts, updates, and deletes use `c`, `u`, and `d`.

To inspect the running services from PowerShell:

```powershell
Invoke-RestMethod http://localhost:8010/api/services | ConvertTo-Json -Depth 5
Invoke-RestMethod http://localhost:8083/connectors/changestream-orders/status | ConvertTo-Json -Depth 5
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic cdc.public.orders --from-beginning --max-messages 3
```

The first command reports each component's live health. The second is Debezium's connector/task status from Kafka Connect. The third reads actual serialized change records from Kafka. Kafka is a broker, so this local stack does not include a separate Kafka web console.

## Make a source change

The quickest way is the **Drive the pipeline** panel on the dashboard at <http://localhost:8010>: insert, update, or delete an order, or send a malformed event, and watch the tables and dead-letter queue update. The equivalent `psql` commands are below if you prefer a terminal.

Insert a row:

```powershell
docker compose exec postgres psql -U postgres -d source_db -c "INSERT INTO orders (customer_name, status, total_cents) VALUES ('Jaya', 'created', 8900);"
```

Update one of the seeded rows:

```powershell
docker compose exec postgres psql -U postgres -d source_db -c "UPDATE orders SET status = 'paid', updated_at = NOW() WHERE id = 1;"
```

Delete a row:

```powershell
docker compose exec postgres psql -U postgres -d source_db -c "DELETE FROM orders WHERE id = 2;"
```

Watch the current orders and change log at <http://localhost:8010>. The API docs are at <http://localhost:8010/docs>. You can also inspect the raw Kafka topic from the broker container:

```powershell
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic cdc.public.orders --from-beginning
```

## See consumer lag

Stop the consumer, make several source changes, and watch the lag increase while the consumer is offline. The API reads committed consumer offsets and Kafka's current end offsets directly from the broker, so this value continues updating while the consumer is stopped.

```powershell
docker compose stop consumer
docker compose exec postgres psql -U postgres -d source_db -c "INSERT INTO orders (customer_name, status, total_cents) VALUES ('Lag Demo', 'created', 1250);"
```

Start the consumer again and watch the lag return toward zero as the read model catches up:

```powershell
docker compose start consumer
```

## Tests

Unit tests cover event parsing and validation (valid operations, tombstones, malformed JSON, unsupported shapes) and need no services:

```powershell
pip install -r requirements-dev.txt
pytest
```

Integration tests apply events to a real PostgreSQL read model and assert the pipeline's guarantees — idempotent replay on the `(topic, partition, offset)` key, updates, deletes, tombstone no-ops, and dead-letter de-duplication. They run only when `TEST_DATABASE_URL` points at a throwaway database, so a normal local run never touches the demo data:

```powershell
$env:TEST_DATABASE_URL = "postgresql://postgres:postgres@localhost:5432/read_model_test"
pytest
```

GitHub Actions runs both suites on every push and pull request against a PostgreSQL service container (see [.github/workflows/ci.yml](.github/workflows/ci.yml)).

## Processing and replay behavior

- The consumer disables Kafka auto-commit. It applies each event and records the topic, partition, and offset in the same PostgreSQL transaction, then commits the Kafka offset.
- If the consumer stops after the database commit but before the Kafka offset commit, Kafka can deliver that record again. The unique `(topic, partition, offset)` key makes projection replay idempotent.
- Debezium emits a delete event followed by a null tombstone. The consumer applies and records the delete event, then commits the tombstone without treating it as another row change.
- Invalid JSON or unsupported event shapes are written to `dead_letters` and then committed, preventing a poison message from blocking the partition. A database outage is not quarantined: the offset remains uncommitted and the event is retried.
- Delivery is **at least once**. This demo does not claim distributed exactly-once processing.

## API endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /guide` | Architecture and hands-on usage guide |
| `GET /api/services` | Live source/read-model PostgreSQL, Kafka broker/topic, Debezium connector/task, and consumer status |
| `GET /api/health` | Consumer heartbeat, online state, broker-derived lag, applied/failed counts, latest event and error |
| `GET /api/orders` | Current read-model orders |
| `GET /api/events?limit=50` | Recent successfully applied Debezium events |
| `GET /api/dead-letters?limit=25` | Quarantined malformed or unsupported records |
| `POST /api/demo/insert` | Insert a sample order into `source_db` (`customer_name`, `status`, `total_cents`) |
| `POST /api/demo/update` | Update a source order's status (`id`, `status`) |
| `POST /api/demo/delete` | Delete a source order (`id`) |
| `POST /api/demo/malformed` | Publish an invalid record to Kafka to demonstrate the dead-letter queue |
| `GET /docs` | Interactive FastAPI API documentation |

The `POST /api/demo/*` actions back the dashboard's control panel so the pipeline can be driven from the browser without a terminal. They are scoped to the sample `orders` table and are safe only for this local demo.

## Reset local demo data

This deletes the local PostgreSQL and Kafka volumes and returns the project to its seeded state:

```powershell
docker compose down -v
docker compose up --build -d
python scripts/register_connector.py
```

## Current scope and limitations

- One PostgreSQL table, one Kafka broker, one topic partition, and one consumer group.
- Compose credentials and local ports are not production-safe; do not put real customer data into this demo.
- The consumer projects the sample order fields. Schema changes require updating the read-model projection.
- Consumer lag is computed from Kafka's committed group offsets and topic end offsets; a brand-new topic/group may report unavailable until Kafka metadata and the first group offsets exist.
- A free public deployment is not part of this first milestone. Kafka, PostgreSQL, and Connect need persistent state and coordinated networking; establish the local pipeline before choosing hosting.

## References

- [Debezium PostgreSQL connector documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Debezium's PostgreSQL Docker Compose tutorial](https://github.com/debezium/debezium-examples/blob/main/tutorial/docker-compose-postgres.yaml)
- [Confluent Python consumer and AdminClient documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html)

## Project objective

See [PROJECT_PROMPT.md](PROJECT_PROMPT.md) for the constraints and acceptance criteria guiding this implementation.
