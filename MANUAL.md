# DataSim user manual

DataSim is a local sandbox for practising data engineering. You draw how data is created and flows (customers, sessions, orders, payments, sensor readings...) on a canvas. DataSim then generates realistic, linked, and deliberately imperfect data into **Kafka**, **PostgreSQL**, **DuckDB** and **files**. Everything runs on your own computer in Docker. No cloud account is needed, and after the first start it works offline.

Use it to practise:
- Kafka consumers, Spark Structured Streaming and Flink jobs
- dbt models and data-quality tests on PostgreSQL
- deduplication, late-data handling and schema-evolution handling
- change data capture (CDC) and slowly changing dimensions
- what happens to a pipeline when Kafka goes down

> DataSim was designed by its author and built with the help of AI (Claude). Feedback and issues are welcome.

---

## Contents

1. [Install and start](#1-install-and-start)
2. [Your first run in five minutes](#2-your-first-run-in-five-minutes)
3. [Services, addresses and passwords](#3-services-addresses-and-passwords)
4. [A tour of the app](#4-a-tour-of-the-app)
5. [Building your own workflow](#5-building-your-own-workflow)
6. [Settings that matter](#6-settings-that-matter)
7. [Messy data and the answer key](#7-messy-data-and-the-answer-key)
8. [Updates, deletes and CDC](#8-updates-deletes-and-cdc)
9. [Simulating a Kafka outage](#9-simulating-a-kafka-outage)
10. [Avro and the schema registry](#10-avro-and-the-schema-registry)
11. [Looking at and using the data](#11-looking-at-and-using-the-data)
12. [Practice ideas](#12-practice-ideas)
13. [Stopping, resetting and updating](#13-stopping-resetting-and-updating)
14. [Troubleshooting](#14-troubleshooting)
15. [FAQ](#15-faq)

---

## 1. Install and start

### What you need

- **Docker Desktop** (Windows or Mac) or **Docker Engine with the Compose plugin** (Linux).
- About **4 GB of free RAM** for Docker and **3 GB of disk** for the images.
- An internet connection **the first time only**, to build the app and download the images.

On Windows, Docker Desktop with the WSL 2 backend is recommended. In Docker Desktop → Settings → Resources, give Docker at least 4 GB of memory.

### Start it

Unzip or clone the project, open a terminal in the folder that holds `docker-compose.yml`, and run:

```bash
docker compose up -d --build
```

The first time takes about 3 to 6 minutes. It builds the DataSim image and downloads Kafka, PostgreSQL, the schema registry, Kafka UI and Adminer. Later starts take a few seconds and work offline:

```bash
docker compose up -d
```

Then open **http://localhost:8080**.

To check everything is running:

```bash
docker compose ps
```

You should see `datasim-app`, `datasim-kafka`, `datasim-postgres`, `datasim-schema-registry`, `datasim-kafka-ui` and `datasim-adminer`, all `running`.

If you have `make`, `make up` and `make down` do the same thing.

---

## 2. Your first run in five minutes

1. Open **http://localhost:8080**. You land on **Projects**.
2. Under **Templates**, pick **E-commerce store** → **Use this template →**. A copy of the template opens in the **Workflow editor**.
3. Look around the canvas. Customers and products on the left create sessions, page views, carts, orders, payments and shipments. On the right are the destinations: Kafka topics, PostgreSQL and DuckDB tables, and files.
4. Press **Run** (top right). Nodes light up and edges animate while data flows. The **Monitor** tab shows events per second and counts of delivered and failed records.
5. When the run says *completed*, look at the data:
   - **Kafka UI**, http://localhost:8081 → Topics → `orders` → Messages
   - **Adminer**, http://localhost:8082 → log in ([credentials below](#3-services-addresses-and-passwords)) → table `orders`
   - **Data explorer** in DataSim → pick the run → preview files or run SQL
6. Click any **edge** on the canvas to see the records that passed along it (the **Connection inspector**).

That's it. Everything else in this manual is about changing what gets generated, and how to use the data.

---

## 3. Services, addresses and passwords

| Service | From your browser / machine | From another Docker container on `datasim-net` |
|---|---|---|
| **DataSim** (UI + API) | http://localhost:8080 | `app:8080` |
| **Kafka** (bootstrap servers) | `localhost:9094` | `kafka:9092` |
| **PostgreSQL 16** | `localhost:5432` | `postgres:5432` |
| **Schema Registry** (Karapace) | http://localhost:8085 | `http://schema-registry:8081` |
| **Kafka UI** | http://localhost:8081 | |
| **Adminer** (PostgreSQL web UI) | http://localhost:8082 | |
| **DuckDB** | file `./data/duckdb/simulator.duckdb` | `/data/duckdb/simulator.duckdb` in the app |

**PostgreSQL credentials**

| | |
|---|---|
| Database | `simulation_db` |
| Username | `sim_user` |
| Password | `sim_password` |
| Schema | `public` |

**Adminer login:** System `PostgreSQL`, Server **`postgres`** (not `localhost`, because Adminer runs inside Docker), Username `sim_user`, Password `sim_password`, Database `simulation_db`.

**Kafka UI** needs no login. Open the `datasim` cluster → **Topics**.

These are local development credentials. Don't expose these ports on a shared or public network: there is no authentication.

Kafka (9094) and PostgreSQL (5432) are not websites. Opening them in a browser shows nothing. Use the web UIs or a client.

The **Infrastructure** page in DataSim shows all of these with copy buttons, a live "reachable" light, ready-made connection strings (JDBC, psql, Python), and Start / Stop / Restart / Logs buttons for the containers.

---

## 4. A tour of the app

The top bar has five pages.

### Projects
- **Templates:** nine ready-made industries: e-commerce, banking, healthcare, logistics, SaaS, insurance, telecom, manufacturing and social media. **Use this template →** makes your own copy.
- **Your projects:** open, duplicate, export (JSON), delete.
- **Import project…:** load a project JSON someone shared with you.

### Workflow editor
- **Left: the palette.** Drag components onto the canvas.
- **Canvas.** Connect an output port (right side of a node) to an input (left side). Select several nodes and press **Group** to make a reusable composite component.
- **Right: the configuration panel** for the selected node:
  - **Simple** / **Advanced** (raw JSON) editing
  - **Schema:** the output fields, each marked generated, inherited or system
  - **Live data:** records from the current run
- **Bottom: Problems** (validation as you edit), **Monitor**, **Logs**.
- **Top bar:**
  - **Run**. The arrow next to it runs with one-off overrides, such as fewer users.
  - **Pause** / **Stop**.
  - **Versions:** every save is a version you can restore.
  - **⚙** project settings.

### Runs & monitoring
Every run is kept with a frozen copy of the project and its random seed:
- **Re-run** reproduces it.
- **Compare runs** puts runs side by side.
- Each output's **Schema registry** tab shows every schema version a destination saw.

### Data explorer
For the selected run:
- Browse and download output files.
- Preview them.
- **SQL console** (DuckDB) over the run's files, or over the DuckDB database.
- **Trace an ID:** paste a `customer_id`, `order_id` or `event_id` and follow it through every output.

### Infrastructure
Status and connection details for Kafka, PostgreSQL, the schema registry and DuckDB, with container controls and logs.

---

## 5. Building your own workflow

The quickest way to learn is to change a template. Make it smaller, add a field, add a destination. To start from scratch: **Projects** → **+ Blank workflow**.

### The components

| Group | Component | Use it for |
|---|---|---|
| Sources | **Entity generator** | A population of things: customers, products, devices, accounts. `out` emits each one once. `active` re-emits them as triggers for activity. |
| | **Timer / ticker** | Something that happens on a schedule: sensor readings, nightly jobs, price updates. |
| Events | **Event generator** | "For each X, N Ys happen later". For example, each customer has about 4 sessions, and each session about 6 page views. Children copy the parent's IDs automatically. |
| | **Entity changes (CDC)** | A source table that changes over time: updates and deletes ([section 8](#8-updates-deletes-and-cdc)). |
| Logic | **Filter / condition** | Keep records matching a condition or a probability. The rest go out of `rejected`. |
| | **Router / branch** | Split into branches by probability or condition. |
| | **Stateful counter** | Running state per key, such as stock or balance, with a reject rule like `state < 0`. |
| Processing | **Transform / enrich** | Compute, rename or drop fields with expressions. |
| | **Window aggregate** | Tumbling event-time windows: counts, sums, averages per hour. |
| Custom code | **Python code** | `def process(record): ...`. Return the record, a list, or `None` to drop it. |
| | **SQL transform** | DuckDB SQL over each batch, available as table `input`. |
| Destinations | **Kafka topic**, **File output**, **PostgreSQL table**, **DuckDB table** | Where the data goes. |

### Fields

Every generator has a **Generated fields** list. Pick a name and a kind:

- **Values:** `int`, `float`, `amount`, `bool`, `choice` (with weights), `timestamp`, `const`, `pattern` (for example `ORD-#####`), `text`, `uuid`, `sequence`
- **Realistic fakes:** name, email, phone, city, country, address, IP, user agent, device, OS, browser, company, job title, product name, IBAN, card brand... Values agree within a record: the city matches the country, the OS matches the device.
- **`ref`:** pick a real ID from another entity. For example, `product_id` on an order picks an existing product.
- **`expr`:** compute from other fields, e.g. `price * quantity` or `if(amount > 100, "high", "normal")`

Numbers can follow distributions: uniform, normal, lognormal (good for prices and latencies) and more.

### How IDs link up

- An entity gets `<entity>_id`, e.g. `customer_id`.
- Child events **inherit every `*_id` field** from their parent, so a page view knows its `session_id` and `customer_id`. You can change this to inherit all fields, or a list you choose.
- Every record gets `event_id`, `event_type` and an event time.
- `correlation_id` is the ID of the root entity. It ties a whole customer journey together, and it's what **Trace an ID** uses.

### Timing

- **Batch mode** (default) generates a historical window, by default 2026-06-01 to 2026-12-01, as fast as possible.
- In realistic mode, activity follows a daily curve (evening peaks, quiet nights) with weekend and seasonal boosts.
- Delays between parent and child follow a distribution. For example, a session starts on average 10 days after sign-up.

### Destinations in detail

- **Kafka topic:**
  - **Topic** name.
  - **Message key:** records with the same key go to the same partition, in order.
  - **Encoding:** JSON, **Avro** (via the schema registry) or **Debezium-style change events**.
  - **Partitions** and **compression**.
- **PostgreSQL / DuckDB table:**
  - **Table** name, created automatically from the data. New fields become new columns.
  - **Write mode:** **append** (every record is a row) or **upsert** (one row per key, which is the current state).
- **File output:** JSON lines, CSV, Parquet or Avro, under `data/runs/<run id>/outputs/<name>/`.

Each destination adds `processing_time`, the time it was delivered. Compare it with `event_time`, which is when the event happened.

Table names are shared by every project that writes to the same database. Two projects writing `orders` write to the same table, so give tables unique names if you need to keep them apart.

---

## 6. Settings that matter

Open **⚙** in the editor. The most useful settings:

| Setting | What it does |
|---|---|
| **Users** | Size of the main population. Start small (200 to 2,000) while experimenting. |
| **Seed** | The same seed gives the same data. Clear it for random data every run. |
| **Start / end time, timezone** | The historical window for batch mode. |
| **Generation mode** | Realistic, random or hybrid. |
| **Execution mode** | **Batch**: generate history and stop. **Continuous**: generate live, forever, until you stop it. **Time speed-up**: how much faster than real time; 3600 means a simulated hour per second. |
| **Max records / max events per second / max duration** | Limits. The first one reached stops the run. A rate limit makes a batch run last longer, which helps when watching it live. |
| **Data quality faults** | Off by default. See [section 7](#7-messy-data-and-the-answer-key). |
| **Answer key & incidents** | The answer key, and scheduled Kafka outages. |
| **Destinations** | Turn Kafka, PostgreSQL and DuckDB on or off for this project. Also: topic prefix, partitions, delivery semantics (at-least-once / at-most-once), schema registry for Avro, PostgreSQL schema, and DuckDB file name. |
| **Resources** | Batch size and queue capacity, for backpressure. |

---

## 7. Messy data and the answer key

Real data is messy, so DataSim can damage some of the data on its way to each destination. Turn on ⚙ **Data quality faults** and set a probability for each:

| Fault | What you get |
|---|---|
| Missing values | A random non-key field becomes `null`. |
| Duplicates | The same record (same `event_id`) is delivered twice. |
| Late events | The event time is shifted back (up to *max delay*), and the record arrives long after newer ones. |
| Out of order | The record arrives a little after the ones that followed it. |
| Invalid values | Negative amounts, `N/A`, `UNKNOWN`, broken emails... |
| Corrupted | A truncated, unparseable payload (Kafka and JSON files). |
| Volume spikes | Occasionally many times more child events. |
| Schema evolution | After N records, a field is added, removed, renamed or changes type. |
| Kafka delivery failures | A share of produce calls "lose their ack". At-least-once delivery then sends them twice; at-most-once loses them. |

IDs and timestamps are never damaged by the value faults, so you can always join records back.

### The answer key

Every fault is written down, so you can check your work:

```
data/runs/<run id>/outputs/_answer_key/answer_key.jsonl
```

Each line has:
- `fault`: the type of fault
- `sink`: which destination
- `event_id`: which record
- for value faults: `field`, `original` (the true value) and `injected` (what was delivered)
- for late events: the true and shifted event times

In the **Data explorer** SQL console, it's the view `_answer_key`:

```sql
SELECT sink, fault, count(*) FROM _answer_key GROUP BY ALL ORDER BY 1, 2;
SELECT * FROM _answer_key WHERE fault = 'duplicate' AND sink = 'PostgreSQL · orders';
```

The same record can be damaged in one destination and clean in another, so always filter on `sink`.

[docs/LEARNING-FEATURES.md](docs/LEARNING-FEATURES.md) has grading examples in SQL and Python.

---

## 8. Updates, deletes and CDC

Most generated data only grows. Real source tables also **change**. The **Entity changes (CDC)** component takes a stream of entities, e.g. customers, and produces their history:

- a **create** (`op = "c"`), then
- **updates** over time (`op = "u"`), each changing one or more fields you choose, with `changed_fields` and `updated_at`, then
- for some entities, a **delete** (`op = "d"`)

Connect it to:
- a **PostgreSQL/DuckDB table in upsert mode**, which gives the **current state**: one row per key, kept up to date, deleted rows removed;
- a **table in append mode**, which gives a full change log;
- a **Kafka topic with Debezium-style encoding**, where each message is `{"before": {...}, "after": {...}, "op": "u", "ts_ms": ..., "source": {...}}`, as CDC tools produce.

The **e-commerce** template already does this:
- `customers_current` is the live customer table in PostgreSQL.
- `customers_cdc` is the change stream in Kafka.

---

## 9. Simulating a Kafka outage

⚙ Settings → **Answer key & incidents** → **+ Kafka outage**. Choose when it starts (seconds after the run starts), how long it lasts, and how:

- **docker / auto:** the Kafka container is really stopped, then started again. Everything that uses Kafka sees it go away: your consumers, Kafka UI and the schema registry.
- **simulated:** only DataSim is cut off from Kafka.

What DataSim does depends on ⚙ Destinations → **Delivery semantics**:
- **at-least-once:** Kafka writes wait. The queues fill, upstream components slow down (backpressure), and everything is delivered once Kafka is back. Nothing is lost, but it arrives late.
- **at-most-once:** records arriving during the outage are dropped. Each is listed in the answer key as `kafka_outage_dropped`.

Batch runs can finish in seconds. Use continuous mode or a **Max events / second** limit, so the run is still going when the outage starts.

---

## 10. Avro and the schema registry

Set a Kafka destination's **Encoding** to **Avro**. DataSim then:
1. works out an Avro schema from the data,
2. registers it in the schema registry (Karapace, http://localhost:8085) under the subject `<topic>-value`,
3. writes each message in the standard Confluent wire format: a magic byte, the schema id, then the Avro data.

Kafka UI decodes these messages for you. Consumers need a schema-registry-aware deserializer: Confluent's Python/Java clients, Spark `from_avro`, or Flink `avro-confluent`.

Try schema evolution (⚙ Data quality faults → simulate schema evolution) on an Avro topic:
- **adding** or **renaming** a field registers a new, compatible version;
- **changing a type** (number → text) is **refused** by the registry, as in production. Those records fail, and the run log shows the registry's error.

```bash
curl http://localhost:8085/subjects
curl http://localhost:8085/subjects/payments-value/versions/latest
```

The e-commerce `payments` topic uses Avro.

---

## 11. Looking at and using the data

| Where | How |
|---|---|
| Kafka | Kafka UI (http://localhost:8081), `kafka-console-consumer`, Python, Spark, Flink. Use `localhost:9094` from your machine and `kafka:9092` from containers. |
| PostgreSQL | Adminer (http://localhost:8082), `docker exec -it datasim-postgres psql -U sim_user simulation_db`, DBeaver, pgAdmin, dbt, Power BI, Tableau, Python. |
| DuckDB | Data explorer → SQL console → DuckDB database; `duckdb -ui data/duckdb/simulator.duckdb`; DBeaver; Python `duckdb.connect(..., read_only=True)`. DuckDB allows one writer at a time, so open the file read-only, or when no run is writing. |
| Files | `data/runs/<run id>/outputs/`. Parquet, CSV, JSON or Avro, ready for pandas, Polars, Spark or DuckDB. |

**[CONNECTING.md](CONNECTING.md)** has copy-paste examples for each tool: Python, Spark, Flink, dbt, DBeaver and BI tools. It also explains how to **move the data elsewhere**:
- to a cloud database (`pg_dump`, `pg_restore`)
- to S3 or cloud warehouses (Parquet exports, BigQuery, Snowflake, Redshift)
- to a cloud Kafka (MirrorMaker 2)
- with Kafka Connect sinks or Debezium

---

## 12. Practice ideas

From easy to hard:

1. **Explore:** run the e-commerce template, and find one customer's whole journey with **Trace an ID**.
2. **SQL:** in Adminer or DuckDB, compute revenue per country per day, the conversion from session to order, and the top products.
3. **Kafka consumer:** write a Python consumer for `orders` that keeps a running revenue total.
4. **dbt:** build staging and mart models on the Postgres tables, and add `unique` / `not_null` tests. Then turn faults on and watch the tests catch them.
5. **Deduplicate:** with faults on, build `orders_clean` without duplicates. Check it against the answer key.
6. **Late data:** with Spark Structured Streaming or Flink, compute hourly revenue with a watermark. Use the answer key to see which late events you kept or dropped.
7. **CDC:** rebuild `customers_current` from the `customers_cdc` topic yourself. Then build an SCD Type 2 customer dimension.
8. **Schema evolution:** make your consumer survive a schema change: a new field, a renamed field, a type change on an Avro topic.
9. **Resilience:** schedule a Kafka outage. Does your consumer crash, retry or wait? Does it handle the burst afterwards?
10. **Your own domain:** model a business you know (a gym, a ride-hailing app, a library) from scratch.

---

## 13. Stopping, resetting and updating

```bash
docker compose stop            # stop, keep everything
docker compose start           # start again
docker compose down            # remove the containers (data in ./data and the Postgres volume stays)
docker compose down -v         # also delete the PostgreSQL data volume
```

- Generated runs, projects and the DuckDB file live in `./data` next to `docker-compose.yml`. Delete that folder to start fresh, or run `make clean`.
- To clear only the Postgres tables: `docker exec datasim-postgres psql -U sim_user simulation_db -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"`
- After downloading a newer version, run `docker compose up -d --build`. Projects you made from an older template keep their old workflow. Create a new project from the template to get its latest version.

---

## 14. Troubleshooting

| Problem | Fix |
|---|---|
| `port is already allocated` on 5432 (a local PostgreSQL is installed) | In `docker-compose.yml`, change the postgres port to `"5433:5432"` and connect to `localhost:5433`. |
| Port 8080, 8081, 8082 or 8085 already in use | Change the left number of that service's `ports:` entry, e.g. `"9080:8080"`. |
| Port 9094 in use | Change it in the kafka `ports` and in both `EXTERNAL://` entries (listeners and advertised listeners). |
| Adminer says it can't connect | Use Server `postgres`, not `localhost`. |
| Postgres or DuckDB tables are empty | The workflow needs **PostgreSQL table** / **DuckDB table** nodes, and the destination must be on in ⚙ Settings → Destinations. The templates have both. Older projects may not. |
| A destination shows failed records | Open the run's **Logs** tab: it says why (Kafka unreachable, a type conflict, a registry refusal...). |
| A Kafka client in another container hangs | Use `kafka:9092` and join the `datasim-net` network. `localhost` inside a container means that container itself. |
| DuckDB file "locked" | Another program has it open for writing. Close it, or open it read-only. |
| Avro topic messages look like binary garbage | That's Avro. Use Kafka UI, or a registry-aware deserializer. |
| First build fails while downloading | It needs internet once: the Rust crates and DuckDB's library are downloaded at build time. Retry when online. |
| Everything is slow or Docker runs out of memory | Lower **Users**, set a rate limit, or give Docker more memory. |
| The Infrastructure page can't start or stop containers | The compose file mounts `/var/run/docker.sock` for that. Without it, use `docker compose` commands instead. |

To see what a service is doing: `docker compose logs -f app`, or `kafka`, `postgres`, `schema-registry`.

---

## 15. FAQ

**Is the data real?**
No. Everything is generated. Names, emails and IBANs are fake, though they look realistic.

**Can I get the same data again?**
Yes. Keep the same seed, or use **Re-run** on the Runs page.

**How much data can it make?**
Millions of records on a laptop. The editor estimates the volume before you run and warns about very large runs. You can always run anyway.

**Do I need to know Rust?**
No. You build everything on the canvas. For custom logic, use the Python or SQL components.

**Does it need the internet?**
Only for the first `docker compose up -d --build`.

**Can I share a project?**
Yes. Export it from Projects as JSON, and the other person uses **Import project…**.

**Is it safe to expose to the internet?**
No. It's a local learning tool: there's no authentication, and the default passwords are public. Keep it on your machine.

**Where's the technical background?**
- [README.md](README.md): overview, defaults and limitations
- [CONNECTING.md](CONNECTING.md): connecting other tools and exporting data
- [docs/LEARNING-FEATURES.md](docs/LEARNING-FEATURES.md): answer key, CDC, outages and schema registry in depth
- [docs/ARCHITECTURE-QA.md](docs/ARCHITECTURE-QA.md): how it works inside
