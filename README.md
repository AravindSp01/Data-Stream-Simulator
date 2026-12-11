# DataSim: visual data simulation platform

**New here? Start with the [user manual](MANUAL.md).**

DataSim lets you draw how data is born and flows (customers, sessions, clicks, orders, payments, sensor readings...) on a node canvas. It then generates realistic, linked synthetic data into **Kafka topics, files (JSON lines, CSV, Parquet, Avro), PostgreSQL and DuckDB**. Everything runs locally and offline in Docker.

- **Engine:** Rust (tokio + axum). Every component runs as its own task, and bounded channels between them give backpressure.
- **UI:** React + TypeScript + React Flow. Nodes glow and edges animate while data flows through them, and you can click any edge to see the records on it.

---
<img width="1917" height="1077" alt="Screenshot 2026-12-11 110815" src="https://github.com/user-attachments/assets/fbbdb36a-f888-4931-ba09-375a746d943d" />

<img width="1917" height="1077" alt="Screenshot 2026-12-11 110859" src="https://github.com/user-attachments/assets/328c9524-ce64-4e05-8397-bc98c8f03704" />

<img width="1917" height="1077" alt="Screenshot 2026-12-11 114544" src="https://github.com/user-attachments/assets/ccd160ad-d04c-4c71-a6a4-4a864f1a3d3f" />

<img width="1917" height="1012" alt="Screenshot 2026-12-11 114621" src="https://github.com/user-attachments/assets/9dfa5fcd-ed33-4504-b876-d2853a5effbe" />

---
## 1. Run it

### With Docker (recommended)

You need Docker Desktop (Windows/Mac) or Docker Engine with the Compose plugin (Linux). From the folder that holds `docker-compose.yml`:

```bash
docker compose up -d --build   # first time, while online: builds the app image (about 3-6 minutes) and pulls Kafka, Postgres, Kafka UI and Adminer
# open http://localhost:8080
docker compose up -d           # later starts, works offline
docker compose down            # stop everything
```

The Makefile has the same commands as shortcuts (`make up`, `make down`) for machines that have `make`; it is optional.

| Service | From your machine | Inside the Docker network |
|---|---|---|
| DataSim UI + API | http://localhost:8080 | `app:8080` |
| Kafka (KRaft, single node) | `localhost:9094` | `kafka:9092` |
| PostgreSQL 16 | `localhost:5432`, db `simulation_db`, user `sim_user`, password `sim_password` | `postgres:5432` |
| DuckDB | file `./data/duckdb/simulator.duckdb` | `/data/duckdb/simulator.duckdb` |
| Schema Registry (Avro schemas) | http://localhost:8085 | `schema-registry:8081` |
| Kafka UI (browse topics and messages) | http://localhost:8081 | `kafka-ui:8080` |
| Adminer (browse PostgreSQL) | http://localhost:8082 | `adminer:8080` |

Kafka UI and Adminer start together with everything else on `docker compose up -d`.

### Web UIs and credentials

**Kafka UI**, http://localhost:8081: no login. Pick the `datasim` cluster, then **Topics**, open a topic and its **Messages** tab.

**Adminer**, http://localhost:8082: log in with

| Field | Value |
|---|---|
| System | `PostgreSQL` |
| Server | `postgres` (the Docker service name; not `localhost`, because Adminer runs inside Docker) |
| Username | `sim_user` |
| Password | `sim_password` |
| Database | `simulation_db` |

Tables are in schema `public` (pick it in Adminer's schema drop-down if another one shows). From your own machine (psql, DBeaver, pgAdmin, Python) use host `localhost`, port `5432`, the same user, password and database, or:

```bash
docker exec -it datasim-postgres psql -U sim_user simulation_db      # then: \dt
```

### Getting data into PostgreSQL and DuckDB

PostgreSQL and DuckDB only receive data from **PostgreSQL table** and **DuckDB table** nodes in the workflow, and only when the destination is on in ⚙ **Settings → Destinations**. The templates include these nodes and have both destinations on: each template loads its core tables (for example `customers`, `products`, `orders`, `payments`, `shipments` in e-commerce) plus every file output into both databases.

Projects created before this change have neither. For such a project, either create it again from its template, or turn on PostgreSQL and DuckDB in ⚙ Settings → Destinations and drag a **PostgreSQL table** / **DuckDB table** node from the palette, set its table name and connect it next to a Kafka node. Then run, and refresh Adminer.

### DuckDB

DuckDB is a file, not a server, so it has no port. The database is `./data/duckdb/simulator.duckdb` next to `docker-compose.yml` (`/data/duckdb/simulator.duckdb` inside the app container). Three ways to look at it:

1. **In the app:** **Data explorer → SQL console → DuckDB database**, then e.g. `SHOW TABLES` or `SELECT * FROM orders LIMIT 20`.
2. **DuckDB's own web UI**, if the DuckDB CLI (2.0 or newer, to match the version the app writes) is installed on your machine:
   ```bash
   duckdb -ui data/duckdb/simulator.duckdb     # opens http://localhost:4213
   ```
   The first start downloads the UI, so it needs internet once.
3. **DuckDB CLI, Python or DBeaver:** `duckdb -readonly data/duckdb/simulator.duckdb`, or `duckdb.connect("data/duckdb/simulator.duckdb", read_only=True)`. In DBeaver, create a DuckDB connection and choose the file.

DuckDB lets only one process write to a file at a time. Open it while no run is writing to it, or read-only. Close outside tools before starting a run that writes to DuckDB, otherwise that run reports the file as locked.

### Learning features

- **Answer key:** every injected fault (duplicate, late, missing value, ...) is listed per run in `outputs/_answer_key/`, with the record ID and the original value, so you can grade your pipeline.
- **Updates, deletes and CDC:** the e-commerce template has a `customers_current` table (upsert) and a `customers_cdc` topic (Debezium format) that change over time.
- **Kafka outage:** schedule Kafka to go down mid-run (⚙ Settings → Answer key & incidents) and see what your producers and consumers do.
- **Schema registry:** Avro topics (e-commerce `payments`) are registered at http://localhost:8085. Breaking schema changes get refused.

Details, settings and exercises: [docs/LEARNING-FEATURES.md](docs/LEARNING-FEATURES.md).

### Moving the data elsewhere

Into a cloud Postgres, S3, BigQuery, Snowflake, Redshift, a cloud Kafka, or an offline machine? See section 5 of [CONNECTING.md](CONNECTING.md). It covers `pg_dump`/`pg_restore`, CSV and Parquet exports, warehouse loads, MirrorMaker 2, Kafka Connect, Debezium and Python.

The **Infrastructure** page in the app shows all of these, with copy buttons, a JDBC URL, a `psql` command, Python snippets and a live reachable / not reachable light. Its Start, Stop, Restart and Logs buttons work because the compose file mounts `/var/run/docker.sock`. Remove that line if you don't want the app to control Docker; everything else still works.

Generated data, projects, versions and run history live in `./data` next to the compose file. To wipe everything, run `make clean`.

### Without Docker (development)

You need Rust 1.85+ (edition 2024), Node 20+ and Python 3 (for Python components). Kafka and Postgres are optional: a destination that is unavailable is reported, not hidden.

DuckDB is not compiled from source: the first `cargo build` downloads DuckDB's official prebuilt library (`libduckdb`, about 20 MB, from install.duckdb.org) into `backend/target/duckdb-download/`, and the binary finds it there automatically on Linux and macOS. On Windows, copy `duckdb.dll` from that folder next to `datasim.exe` (in `backend/target/release/`). Offline machines can point the build at a library they already have with `DUCKDB_DOWNLOAD_LIB=0 DUCKDB_LIB_DIR=<folder with libduckdb>`.

```bash
docker compose up -d kafka postgres                     # optional destinations
cd backend && DATASIM_KAFKA_BOOTSTRAP=localhost:9094 \
  DATASIM_DATA_DIR=../data DATASIM_TEMPLATES_DIR=./templates cargo run --release
cd frontend && npm install && npm run dev               # http://localhost:5173
```

You can also build the UI once (`npm run build`) and open http://localhost:8080. The backend serves `frontend/dist` itself.

### Check it works

```bash
python3 tools/smoke_test.py            # runs all 9 templates (Kafka off)
python3 tools/smoke_test.py --kafka    # same, sending to Kafka
python3 tools/db_test.py               # e-commerce into PostgreSQL + DuckDB
```

---

## 2. Using it

1. **Projects:** start from one of 9 templates (e-commerce, banking, healthcare, logistics, SaaS, insurance, telecom, manufacturing, social media) or from a blank canvas. You can also duplicate, export and import projects as JSON.
2. **Workflow editor:**
   - Drag components from the palette and connect their ports.
   - Click a node to configure it in **Simple** or **Advanced** mode, see its output **Schema** (each field is tagged as generated, inherited or system), and its **Live data**.
   - Select several nodes and press **Group** to make a composite component. Double-click it to drill in, save it to the **Library**, and reuse it.
   - The **Problems** panel validates as you edit: cycles, unconnected ports, bad expressions and missing references.
3. **Settings (⚙):**
   - Population size, seed, historical time window, timezone.
   - Generation mode (realistic, random or hybrid) and execution mode (batch or continuous).
   - Limits, realism profile (daily curve, weekend and month factors), fault injection, output formats and which destinations are on.
   - Any node can override the global generation mode.
4. **Run:**
   - Press **Run** (the arrow next to it runs with one-off overrides).
   - Nodes light up and edges animate. The **Monitor** tab shows events/sec, delivered, failed, CPU and memory. **Logs** streams engine messages. The **Connection inspector** shows the records on a clicked edge.
   - You can **pause, resume or stop** at any time and run several projects at once.
5. **Runs & monitoring:**
   - Every run keeps a frozen snapshot of the project and its seed, so **Re-run** reproduces it exactly.
   - Compare runs side by side. See the per-output **schema registry** with every schema version, for example after schema-evolution faults.
6. **Data explorer:**
   - Browse and preview every output file, and download it.
   - Use the **SQL console** (DuckDB) over the run's files or over the DuckDB database.
   - Use **Trace an ID** to follow one `customer_id` or `order_id` across every output.

### Components

| Group | Component | What it does |
|---|---|---|
| Sources | **Entity generator** | A population (users, products, devices...). `out` emits each entity once; `active` re-emits them as they come back. Other nodes can look entities up with `ref` fields. |
| | **Timer / ticker** | Emits on a fixed interval (sensor readings, batch jobs). |
| Events | **Entity changes (CDC)** | Turns entities into a source table's change history: create, updates over time (`changed_fields`, `updated_at`) and some deletes, with `op` = c / u / d. Send it to an upsert-mode table for the current state, or to Kafka as Debezium-style events. |
| | **Event generator** | For every incoming record, emits N child events (fixed, Poisson, uniform, Bernoulli or geometric) after a delay (fixed, exponential, normal or uniform). It **inherits IDs automatically** (every `*_id` field), or all fields, or a list you choose, and adds `parent_event_id` and `correlation_id`. |
| Logic | **Filter / condition** | Keeps records by expression or by probability. Rejected records go out of a second port. |
| | **Router / branch** | Several outputs, by probability or by condition, plus a default. |
| | **Stateful counter** | Keeps a running value per key (inventory, balance, quota) and rejects when a rule fails. |
| Processing | **Transform / enrich** | Sets, renames, drops or computes fields with expressions. |
| | **Window aggregate** | Tumbling windows by event time, with allowed lateness. |
| Custom code | **Python code** | `def process(record): return record` (or a list, or None). Runs sandboxed: network and file access are off unless you allow them. |
| | **SQL transform** | DuckDB SQL over each batch, as table `input`. |
| Destinations | **Kafka topic**, **File output**, **PostgreSQL table**, **DuckDB table** | Each destination applies fault injection, adds `processing_time`, registers its schema and reports delivered and failed counts. Kafka encodes JSON, Avro (registered in the schema registry) or Debezium-style change events. Tables append, or upsert by key. |
| Structure | **Composite**, **Note** | Grouped sub-flows, and sticky notes. |

Field kinds include:
- Generated values: `uuid`, `sequence`, `int`, `float`, `amount`, `bool`, `choice` (weighted), `timestamp`, `const`, `expr`, `ref` (a field of an entity from another node), `pattern` such as `ORD-#####`, and `text`.
- More than 35 realistic fakes, consistent within a record: name, email, phone, city, country, latitude, user agent, device, OS, browser, IBAN, card...

Expressions use [evalexpr](https://docs.rs/evalexpr) syntax: `amount * 1.2`, `if(price > 100, "premium", "standard")`, `random()`.

---

## 3. Defaults and decisions I made

The spec left these open, so I chose:

- **Population:** 1,000 users. **Seed:** 42, so runs are reproducible by default; clear it in settings for a random seed. **Time window:** 2026-06-01 to 2026-12-01, UTC.
- **Realistic mode:**
  - Activity follows a consumer daily curve (evening peak, quiet nights).
  - Weekends are 1.3×, November 1.5× and December 1.8×.
  - Counts and delays follow their configured distributions.
  - Random mode spreads time evenly. Hybrid uses realistic time with random values.
- **Continuous mode:**
  - Entities come back at 20 per second (`continuous_rate`).
  - Delays between related events are divided by a **time speed-up of 3600**, so one simulated hour passes every real second. Set it to 1 for true real time.
  - Stopping a continuous run discards events that were scheduled for the future, and logs how many.
- **Limits:** batch runs stop when the graph is exhausted. Max records, max duration and a rate limit can be combined, and the first one reached stops the run. Runs over 20 M estimated records or 2 GB estimated memory show a warning you can dismiss; values are never reduced silently.
- **Faults:** off by default. When on, the defaults are:
  - 1% each of missing values, duplicates, late events (up to 1 h) and out-of-order events.
  - 0.5% invalid records, 0% corrupted.
  - Spikes and schema evolution are off until you set them.
- **Kafka:**
  - Topics are auto-created with 3 partitions and replication 1. Messages are keyed by the sink's `key_field` (templates use the main entity ID) with Kafka's murmur2 partitioner, or spread round-robin when no key is set.
  - The value format is JSON. Avro is available as a plain Avro datum; there is no schema registry service, but the `.avsc` file is saved with the run.
  - You can simulate a delivery failure rate with at-least-once or at-most-once behaviour.
- **Files:** the project default is JSON lines, and each File node can pick CSV, Parquet (snappy) or Avro instead; the templates use Parquet. Files are not rotated unless you set records per file. Each output's folder is under `data/runs/<run>/outputs/<name>/`.
- **PostgreSQL / DuckDB:** tables are created from the data. New fields from schema evolution become new columns (`ALTER TABLE ... ADD COLUMN`), and loads use COPY or `INSERT BY NAME`.
- **IDs:** every event gets `event_id`, `event_type`, `event_time` and `correlation_id`, which is the root entity's ID so a whole journey can be traced. The internal `_ts` field is removed at destinations.

## 4. Limitations (honest list)

- **Connections:** there are no loops in a workflow (the graph must be acyclic). A composite has one input, which is broadcast to its inner nodes.
- **Pause:** paused state is in memory only. A run doesn't survive an app restart, though its snapshot does, so you can re-run it.
- **Python sandbox:** it is best-effort. It blocks sockets and `open`, but it isn't a security boundary. Don't run untrusted code.
- **Custom Rust logic:** you add it as a new node kind in `backend/src/engine/nodes.rs`. Rust plugins aren't loaded at runtime.
- **Formats and integrations:** there is no Protobuf output, no Kafka schema registry service, and no upload of external data (out of scope per the spec).
- **Event times:** child events can fall after the end of the time window, as with real journeys that run past a cut-off. Use a Filter on `event_time` if you need a hard cut.
- **DuckDB library:** the app links DuckDB 2.0.1 as a prebuilt shared library instead of compiling it, which keeps the first build to a few minutes. The library must be downloadable once at build time.

## 5. Layout

```
backend/            Rust engine + REST/WebSocket API
  src/engine/       graph analysis, node runtime, data generation, faults, sinks, DuckDB
  src/infra.rs      Kafka/Postgres/DuckDB status, connection details, Docker control
  templates/        9 industry templates (JSON; built by tools/make_templates.py)
frontend/           React + TypeScript + React Flow UI
tools/              template generator, smoke and database tests
Dockerfile          multi-stage: UI build, Rust build, slim runtime with python3
docker-compose.yml  app + Kafka + PostgreSQL (+ optional Kafka UI)
```

### API at a glance

| Area | Endpoints |
|---|---|
| Projects | `GET/POST /api/projects`, `GET/PUT/DELETE /api/projects/{id}`, versions, restore, export, import |
| Templates | `GET /api/templates`, `POST /api/projects/from-template/{id}` |
| Validation | `POST /api/validate` (schemas, issues, volume estimate) |
| Runs | `POST /api/runs`, `GET /api/runs/{id}`, `/pause`, `/resume`, `/stop`, `/rerun`, `/logs`, `/samples`, `/files`, `/preview`, `/download`, `/trace` |
| Query and live data | `POST /api/query` (DuckDB), `GET /api/ws` (live metrics every 500 ms) |
| Infrastructure | `GET /api/infra`, `POST /api/infra/{service}/{start\|stop\|restart\|create}` |
