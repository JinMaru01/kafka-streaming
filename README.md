# Kafka Streaming → Oracle

A self-contained Docker playground for **streaming data into Oracle through Kafka**,
demonstrating the three integration patterns you'll actually use in production —
including a combined **banking fraud-detection** simulation that uses all three.

```
Pattern A  Change Data Capture   Postgres ──(Debezium)──▶ Kafka ──(JDBC sink)──▶ Oracle
Pattern B  Direct event producer  Python  ─────────────▶ Kafka ──(JDBC sink)──▶ Oracle
Pattern C  Streaming API → sink   FastAPI ──▶ Python ───▶ Kafka ──(JDBC sink)──▶ Oracle
```

## Stack

| Service     | Image                                  | Purpose                          | Host port |
|-------------|----------------------------------------|----------------------------------|-----------|
| `kafka`     | confluentinc/cp-kafka:7.6.1 (KRaft)    | Broker (no Zookeeper)           | 9092      |
| `postgres`  | postgres:16                            | CDC source DB (logical WAL)     | 5432      |
| `oracle`    | gvenzl/oracle-xe:21-slim               | Sink DB (system of record)      | 1521      |
| `connect`   | built from `./connect`                 | Debezium + JDBC + Oracle driver | 8083      |
| `kafka-ui`  | provectuslabs/kafka-ui                 | Web UI (topics, connectors)     | 8080      |

The `connect` image is built locally to bundle the Debezium Postgres connector,
the Confluent JDBC connector, and the Oracle JDBC driver (`ojdbc11`).

## Prerequisites

- Docker Desktop with Compose v2, ~6 GB free RAM (Oracle XE is the heavy part)
- Python 3.10+ for the producer/API scripts

## Quick start

```powershell
# 1. Build the Connect image and start all services
docker compose up -d --build

# 2. Wait until everything is healthy (Oracle takes a few minutes the first time)
docker compose ps

# 3. Register every connector (source first, then sinks)
./register-all.ps1

# 4. Install the Python deps used by the producers/APIs
pip install -r producer/requirements.txt
pip install -r api/requirements.txt
```

Open the Kafka UI at <http://localhost:8080> to watch topics and connector status.

**Connecting to Oracle** (e.g. DBeaver): host `localhost`, port `1521`,
**Service Name** `XEPDB1` (not SID), user `kafka`, password `kafka`.
JDBC URL: `jdbc:oracle:thin:@localhost:1521/XEPDB1`.

---

## The streaming scenarios

### Pattern A — Change Data Capture (Postgres → Oracle)

Debezium tails the Postgres WAL (`wal_level=logical`, `pgoutput`) and streams every
insert/update/delete; the JDBC sink upserts (and deletes) by primary key into Oracle.

```powershell
# customers table -> Oracle CUSTOMERS
docker compose exec postgres psql -U postgres -d sourcedb -c `
  "INSERT INTO customers (id, first_name, last_name, email) VALUES (1, 'Ada', 'Lovelace', 'ada@example.com');"
# ...appears in Oracle CUSTOMERS within ~1s
```

Connectors: `postgres-source` → topics `src.public.*` → `oracle-sink` (CUSTOMERS),
`oracle-sink-accounts` (ACCOUNTS).

### Pattern B — Direct Kafka producer (Python → Oracle)

A Python producer publishes JSON messages (each carrying its own Connect schema, so
no Schema Registry is needed) and the JDBC sink lands them in Oracle.

```powershell
python producer/producer.py --count 20      # -> Kafka py.customers -> Oracle PY_CUSTOMERS
```

Connector: `oracle-sink-py`.

### Pattern C — Streaming API → Oracle (ML model monitoring)

A FastAPI service streams model-performance metrics (NDJSON); a bridge consumes that
stream and produces to Kafka, where the sink appends rows to Oracle (time-series,
`insert.mode=insert`).

```powershell
# Terminal 1: the mock metrics API
cd api; uvicorn app:app --port 8000
# Terminal 2: bridge the stream into Oracle MODEL_PERFORMANCE
python producer/stream_model_perf.py --count 50 --interval 1
```

Connector: `oracle-sink-model`.

---

## Banking fraud-detection simulation (A + B + C together)

A realistic mini-pipeline combining all three patterns:

```
            Postgres accounts ──(CDC, Pattern A)──────────────▶ Oracle ACCOUNTS
bank_simulator ┬─ transaction (Pattern B) ───────────────────▶ Oracle TRANSACTIONS
               └─ POST /score → fraud_api (Pattern C) ────────▶ Oracle FRAUD_SCORES
```

```powershell
# 1. (Pattern C service) start the fraud-scoring API
cd api; uvicorn fraud_api:app --port 8001

# 2. (Pattern A) create + seed core-banking accounts, apply some balance updates
python producer/seed_accounts.py --accounts 8 --updates 3

# 3. (Patterns B + C) stream transactions; each is produced AND scored live
python producer/bank_simulator.py --count 50 --interval 0.5
```

Then join across the three tables in Oracle:

```sql
SELECT a.customer_name, t.amount, t.country, t.channel,
       f.decision, f.fraud_score, f.reason
FROM   fraud_scores f
JOIN   transactions t ON t.txn_id = f.txn_id
JOIN   accounts     a ON a.account_id = f.account_id
WHERE  f.decision <> 'APPROVE'
ORDER  BY f.fraud_score DESC;
```

Design notes (why it looks like a real banking pipeline):
- Transactions are **keyed by `account_id`** so a single account's events stay ordered.
- Accounts upsert by PK with **deletes enabled** (full CDC).
- Transactions/scores are **idempotent** (upsert by `txn_id`) — safe against replays.
- The scoring API is **decoupled**: swap the rule-based mock for a real ML model
  without touching the streaming plumbing.
- Every sink has a **dead-letter queue** (`dlq.*`) so one bad message can't stall it.

---

## Connectors

| Connector                   | Topic(s)                | Oracle table        | Mode                     |
|-----------------------------|-------------------------|---------------------|--------------------------|
| `postgres-source`           | `src.public.*`          | —                   | Debezium CDC source      |
| `oracle-sink`               | `src.public.customers`  | `CUSTOMERS`         | upsert + delete (CDC)    |
| `oracle-sink-accounts`      | `src.public.accounts`   | `ACCOUNTS`          | upsert + delete (CDC)    |
| `oracle-sink-transactions`  | `bank.transactions`     | `TRANSACTIONS`      | upsert by `txn_id`       |
| `oracle-sink-fraud`         | `fraud.scores`          | `FRAUD_SCORES`      | upsert by `txn_id`       |
| `oracle-sink-py`            | `py.customers`          | `PY_CUSTOMERS`      | upsert by `id`           |
| `oracle-sink-model`         | `model.performance`     | `MODEL_PERFORMANCE` | append (time-series)     |

Common settings: JSON converters with `schemas.enable=true` (no Schema Registry),
`quote.sql.identifiers=never` (clean upper-cased Oracle columns), and
`errors.tolerance=all` + a DLQ on every sink.

## Project layout

```
.
├── docker-compose.yml          # Kafka + Postgres + Oracle + Connect + Kafka-UI
├── register-all.ps1            # register every connector in one shot
├── connect/Dockerfile          # Connect image: Debezium + JDBC + Oracle driver
├── connectors/                 # one JSON per connector
├── postgres/                   # init.sql (customers), accounts.sql
├── api/
│   ├── app.py                  # Pattern C: mock model-performance API (:8000)
│   ├── fraud_api.py            # Banking Pattern C: fraud-scoring API (:8001)
│   └── requirements.txt
└── producer/
    ├── producer.py             # Pattern B: Python -> py.customers
    ├── insert_postgres.py      # Pattern A driver: insert into Postgres customers
    ├── stream_model_perf.py    # Pattern C bridge: model API -> Kafka
    ├── seed_accounts.py        # Banking Pattern A: manage accounts table
    ├── bank_simulator.py       # Banking Patterns B + C: transactions + scoring
    └── requirements.txt
```

## Useful commands

```powershell
# Connector status
curl http://localhost:8083/connectors?expand=status

# Watch a topic live (start BEFORE producing)
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic bank.transactions --from-beginning

# Inspect a dead-letter queue
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic dlq.oracle-sink --from-beginning

# Connect logs (most issues show up here)
docker compose logs -f connect

# Tear down (including volumes / replication slot)
docker compose down -v
```

## Notes & gotchas

- First Oracle startup initializes the DB (~2–4 min); `connect` waits for it.
- Only Debezium should write to `src.public.*` topics — producing raw text there
  will poison the sink (it expects the Debezium JSON envelope). Use the `py.*` /
  `bank.*` / `model.*` topics for your own producers.
- Oracle uppercases unquoted identifiers; field names avoid reserved words
  (e.g. `precision_score`, not `precision`).
- The passwords here (`postgres`, `oracle`, `kafka`) are throwaway local demo
  credentials — do not reuse them anywhere real.
