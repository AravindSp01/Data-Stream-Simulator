# Connecting DataSim to other tools

DataSim writes to three places you can plug other tools into:

| What | From your machine | From another Docker container |
|---|---|---|
| **Kafka** | `localhost:9094` | `kafka:9092` (container must join the `datasim-net` network) |
| **Schema Registry** | http://localhost:8085 | `http://schema-registry:8081` (same network) |
| **PostgreSQL** | `localhost:5432`, database `simulation_db`, user `sim_user`, password `sim_password` | `postgres:5432` (same network) |
| **Files and DuckDB** | the `data/` folder next to `docker-compose.yml` | mount that folder |

The **Infrastructure** page in the app (http://localhost:8080) shows these same details with copy buttons.

> **Why `localhost:9094` and `localhost:5432` don't open in a browser:** Kafka and PostgreSQL speak their own protocols, not HTTP. A browser shows nothing or "connection reset". Use one of the clients below, or the web UIs in section 1.

Make sure Kafka and Postgres are actually receiving data: a project writes to PostgreSQL or DuckDB only if its workflow has **PostgreSQL table** / **DuckDB table** nodes and the destination is on in ⚙ **Settings** → **Destinations**. The templates have both; projects made before they did can be re-created from the template, or given those nodes by hand.

---

## 1. Quickest look: web UIs in your browser

Both start with `docker compose up -d`, together with everything else.

- **Kafka UI** at http://localhost:8081 lists topics. Open one, then the **Messages** tab, to see the generated events live.
- **Adminer** at http://localhost:8082 browses PostgreSQL. Log in with:
  - System: `PostgreSQL`
  - Server: `postgres`
  - Username: `sim_user`
  - Password: `sim_password`
  - Database: `simulation_db`

Tables are in schema `public`.

---

## 2. Kafka

Topics are named after the Kafka nodes in your workflow (`orders`, `page_views`, ...) plus an optional prefix from Settings. Each message:

- **Value:** a JSON object, or an Avro datum if you chose Avro.
- **Key:** the Kafka node's key field, for example `order_id` on `orders` or `customer_id` on `customers`. Messages with the same key go to the same partition, in order.
- **Headers:** `event_type` and `producer: datasim`.

### a) Command line, nothing to install

Kafka's own tools are inside the Kafka container:

```powershell
# list topics
docker exec -it datasim-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# read a topic from the start (Ctrl+C to stop)
docker exec -it datasim-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --property print.key=true
```

### b) Python

```powershell
pip install confluent-kafka
```

```python
import json
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9094",
    "group.id": "my-analysis",
    "auto.offset.reset": "earliest",
})
c.subscribe(["orders", "payments"])

while True:
    msg = c.poll(1.0)
    if msg is None or msg.error():
        continue
    event = json.loads(msg.value())
    print(msg.topic(), msg.key(), event["event_type"], event.get("amount"))
```

### c) Apache Spark (Structured Streaming)

Start Spark with the Kafka package that matches your Spark and Scala versions, for example `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:<your Spark version>`.

```python
from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("datasim").getOrCreate()

schema = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("event_time", T.TimestampType()),
])

orders = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "localhost:9094")
          .option("subscribe", "orders")
          .option("startingOffsets", "earliest")
          .load()
          .select(F.from_json(F.col("value").cast("string"), schema).alias("o"))
          .select("o.*"))

revenue = (orders.withWatermark("event_time", "1 hour")
           .groupBy(F.window("event_time", "1 hour"))
           .agg(F.sum("amount").alias("revenue")))

revenue.writeStream.outputMode("update").format("console").start().awaitTermination()
```

The schema registry on each run's page (**Runs & monitoring**) lists every field and type to copy into the `StructType`.

This is a good way to test late and out-of-order handling. Turn on **Fault injection** in Settings and watch what your watermark drops.

### d) Apache Flink SQL

You need the `flink-sql-connector-kafka` jar that matches your Flink version.

```sql
CREATE TABLE orders (
  order_id    STRING,
  customer_id STRING,
  amount      DOUBLE,
  event_time  TIMESTAMP_LTZ(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders',
  'properties.bootstrap.servers' = 'localhost:9094',
  'properties.group.id' = 'flink-demo',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

SELECT TUMBLE_START(event_time, INTERVAL '1' HOUR) AS hour, SUM(amount) AS revenue
FROM orders
GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR);
```

`json.ignore-parse-errors` matters when **corrupted records** are enabled in fault injection. Those are deliberately broken JSON.

### e) Another Docker container (your own app, Kafka Connect, ...)

A container must **not** use `localhost:9094`. Inside a container, `localhost` means the container itself. Instead, attach it to DataSim's network and use `kafka:9092`:

```powershell
docker run --rm -it --network datasim-net apache/kafka:3.9.1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders --from-beginning
```

In your own `docker-compose.yml`:

```yaml
services:
  my-consumer:
    image: my-app
    environment:
      KAFKA_BOOTSTRAP: kafka:9092
    networks: [datasim-net]
networks:
  datasim-net:
    external: true
```

---

## 3. PostgreSQL

Each PostgreSQL node writes to a table in schema `public` (changeable in Settings). Tables are created automatically from the data. New fields, for example from schema-evolution faults, become new columns.

### a) Command line, nothing to install

```powershell
docker exec -it datasim-postgres psql -U sim_user simulation_db
```

```sql
\dt                                  -- list tables
SELECT event_type, count(*) FROM orders GROUP BY 1;
```

### b) Desktop tools: DBeaver, pgAdmin, DataGrip, TablePlus

Create a new PostgreSQL connection with:
- Host `localhost`, port `5432`
- Database `simulation_db`
- User `sim_user`, password `sim_password`

JDBC URL: `jdbc:postgresql://localhost:5432/simulation_db`

### c) Python / pandas

```powershell
pip install "psycopg[binary]" sqlalchemy pandas
```

```python
import pandas as pd
from sqlalchemy import create_engine

engine = create_engine("postgresql+psycopg://sim_user:sim_password@localhost:5432/simulation_db")
df = pd.read_sql("SELECT * FROM orders WHERE amount > 100", engine)
print(df.describe())
```

### d) dbt

```powershell
pip install dbt-postgres
```

`~/.dbt/profiles.yml`:

```yaml
datasim:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      port: 5432
      user: sim_user
      password: sim_password
      dbname: simulation_db
      schema: analytics      # dbt builds its models here
      threads: 4
```

In `models/sources.yml`:

```yaml
sources:
  - name: datasim
    schema: public
    tables: [{ name: orders }, { name: page_views }]
```

Then write models such as `select * from {{ source('datasim', 'orders') }}`. Simulated duplicates and missing values make good material for dbt tests (`unique`, `not_null`).

### e) BI tools: Power BI, Tableau, Metabase, Superset

- **Power BI Desktop:** Get Data → PostgreSQL database. Server `localhost:5432`, database `simulation_db`, Database authentication with `sim_user` / `sim_password`.
- **Tableau:** Connect → PostgreSQL, same details.
- **Metabase or Superset in Docker:** run them on the `datasim-net` network and use host `postgres`, port `5432`. Not `localhost`, as with Kafka above.

---

## 4. Output files and DuckDB

Every run writes its file outputs to `data/runs/<run id>/outputs/<output name>/` as Parquet, CSV, JSON lines or Avro. The DuckDB destination writes to `data/duckdb/simulator.duckdb`.

### pandas / Polars

```python
import pandas as pd
df = pd.read_parquet(r"data\runs\run-20261210-105403-3570f4\outputs\customers")
```

### DuckDB CLI or Python

```python
import duckdb
con = duckdb.connect(r"data\duckdb\simulator.duckdb", read_only=True)
print(con.sql("SELECT count(*) FROM orders"))

# or straight over a run's files, no database needed
print(duckdb.sql(r"SELECT country, count(*) FROM 'data/runs/<run id>/outputs/customers/*.parquet' GROUP BY 1"))
```

DuckDB allows only one writer at a time. Open the database file read-only, as above, or while no run is writing to it.

### Spark batch

```python
spark.read.parquet("data/runs/<run id>/outputs/customers").show()
```

You can also skip all of this and use the app's own **Data explorer**: preview, SQL console and Trace an ID.

---

## 5. Moving the data somewhere else (cloud or offline)

DataSim's Kafka and PostgreSQL run on your machine with no public address, so a cloud service can't pull from them. Always **push** from your machine: export to files and upload them, or run a small forwarder (MirrorMaker, Kafka Connect, a script) next to DataSim that sends the data out. Every option below works offline too: just point it at another local system instead of a cloud one.

Pick by what you need:

| You want | Use |
|---|---|
| A one-off copy of the tables | 5.1 `pg_dump` / CSV / Parquet export |
| The same tables in a managed Postgres (RDS, Cloud SQL, Azure, Supabase, Neon...) | 5.1 a) `pg_dump` + `pg_restore` |
| Files in S3 / GCS / Azure Blob, or loaded into BigQuery, Snowflake, Redshift, Databricks | 5.1 c) Parquet via DuckDB, then 5.1 d) |
| A live stream into a cloud Kafka (Confluent Cloud, Amazon MSK, Azure Event Hubs, Aiven, Redpanda) | 5.2 b) MirrorMaker 2 |
| A live stream into S3, Snowflake, BigQuery, Elasticsearch... | 5.2 c) Kafka Connect |
| Postgres changes as a stream | 5.1 e) Debezium |
| Full control | 5.1 f) / 5.2 d) Python |

> Credentials below (`<...>`) are placeholders. Keep real keys out of files you commit.

### 5.1 From PostgreSQL

#### a) Whole database: `pg_dump` and `pg_restore`

The dump is written inside the container and copied out, which avoids encoding problems with `>` in Windows PowerShell:

```powershell
docker exec datasim-postgres pg_dump -U sim_user -d simulation_db -Fc -f /tmp/simulation.dump
docker cp datasim-postgres:/tmp/simulation.dump .
```

Restore it into any PostgreSQL 16 or newer: a managed cloud database, another server, or a local install. `pg_restore` comes with any PostgreSQL client install, or run it from the container:

```powershell
pg_restore --no-owner --no-privileges -h <host> -p 5432 -U <user> -d <database> simulation.dump

# without a local client: copy the dump in, restore from the container
docker exec -e PGPASSWORD=<password> datasim-postgres pg_restore --no-owner --no-privileges -h <host> -U <user> -d <database> /tmp/simulation.dump
```

Add `-t orders -t customers` to `pg_dump` for just some tables. For a plain SQL script any tool can run, use `-Fp -f /tmp/simulation.sql`.

#### b) One table as CSV

```powershell
docker exec datasim-postgres psql -U sim_user -d simulation_db -c "\copy orders TO '/tmp/orders.csv' WITH (FORMAT csv, HEADER)"
docker cp datasim-postgres:/tmp/orders.csv .
```

CSV opens in Excel and loads into almost anything, but loses types. Prefer Parquet for warehouses.

#### c) Tables as Parquet, locally or straight to cloud storage (DuckDB)

With the DuckDB CLI on your machine (`duckdb`), no Python needed:

```sql
INSTALL postgres; LOAD postgres;
ATTACH 'host=localhost port=5432 dbname=simulation_db user=sim_user password=sim_password' AS pg (TYPE postgres, READ_ONLY);

-- to a local file
COPY pg.public.orders TO 'orders.parquet' (FORMAT parquet);

-- or straight to S3 (GCS works the same with TYPE gcs and gs:// paths; Azure with the azure extension)
INSTALL httpfs; LOAD httpfs;
CREATE SECRET s3 (TYPE s3, KEY_ID '<access key>', SECRET '<secret key>', REGION '<region>');
COPY pg.public.orders TO 's3://<bucket>/datasim/orders.parquet' (FORMAT parquet);
```

The DuckDB destination's own tables export the same way: `ATTACH 'data/duckdb/simulator.duckdb' AS sim (READ_ONLY); COPY sim.orders TO 'orders.parquet' (FORMAT parquet);`. Each run's file outputs are already Parquet/CSV/JSON in `data/runs/<run id>/outputs/`, ready to upload as they are.

#### d) Loading the files into a cloud warehouse

| Warehouse | Load a Parquet file |
|---|---|
| **BigQuery** | `bq load --source_format=PARQUET <dataset>.orders orders.parquet` (or a `gs://` path) |
| **Snowflake** | `PUT file://orders.parquet @~/datasim;` then `COPY INTO orders FROM @~/datasim/orders.parquet FILE_FORMAT=(TYPE=PARQUET) MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE;` (create the table first, or use `INFER_SCHEMA`) |
| **Redshift** | upload to S3, then `COPY orders FROM 's3://<bucket>/datasim/orders.parquet' IAM_ROLE '<role arn>' FORMAT AS PARQUET;` |
| **Databricks / Spark** | upload to cloud storage, then `spark.read.parquet("s3://<bucket>/datasim/orders.parquet").write.saveAsTable("orders")` |
| **Microsoft Fabric / Synapse** | upload to OneLake / ADLS, then load the Parquet file as a table from the Lakehouse UI or `COPY INTO` |
| **Offline (another laptop, air-gapped server)** | copy the `.dump`, `.parquet` or `.csv` files over and use 5.1 a) or the target's own import |

#### e) Continuous: every change as a stream (Debezium CDC)

To stream inserts from DataSim's Postgres into Kafka (and from there anywhere, 5.2), Postgres needs logical replication. Add this to the `postgres` service in `docker-compose.yml` and run `docker compose up -d`:

```yaml
    command: ["postgres", "-c", "wal_level=logical"]
```

Then run Kafka Connect (5.2 c) with the Debezium PostgreSQL connector (`confluent-hub install --no-prompt debezium/debezium-connector-postgresql:latest`) and register:

```json
{
  "name": "datasim-pg-cdc",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "sim_user",
    "database.password": "sim_password",
    "database.dbname": "simulation_db",
    "topic.prefix": "pgcdc",
    "table.include.list": "public.orders,public.customers"
  }
}
```

Each table becomes a topic such as `pgcdc.public.orders`. Usually you don't need this: DataSim already writes the same records to Kafka directly.

#### f) Python, to anything

```python
import pandas as pd
from sqlalchemy import create_engine

src = create_engine("postgresql+psycopg://sim_user:sim_password@localhost:5432/simulation_db")
df = pd.read_sql("SELECT * FROM orders", src)

df.to_parquet("orders.parquet")                                    # file
df.to_sql("orders", create_engine("<target SQLAlchemy URL>"), if_exists="append", index=False)  # MySQL, SQL Server, Snowflake, another Postgres...
# BigQuery: pip install pandas-gbq;  df.to_gbq("<dataset>.orders", project_id="<project>")
```

For large tables, read in chunks: `pd.read_sql(..., chunksize=100_000)`.

### 5.2 From Kafka

#### a) Topic to a file (offline copy)

```powershell
docker exec datasim-kafka sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 15000 > /tmp/orders.ndjson"
docker cp datasim-kafka:/tmp/orders.ndjson .
```

It stops 15 seconds after the last message. One JSON record per line: load it with `duckdb -c "COPY (SELECT * FROM 'orders.ndjson') TO 'orders.parquet'"`, pandas `read_json(lines=True)`, BigQuery (`--source_format=NEWLINE_DELIMITED_JSON`) or Snowflake.

To replay it into another Kafka later: `kafka-console-producer.sh --bootstrap-server <broker> --topic orders < orders.ndjson`.

#### b) Live copy into a cloud Kafka: MirrorMaker 2

MirrorMaker 2 ships with Kafka, so nothing to install. Save as `mm2.properties` (this example is for Confluent Cloud; see the notes for others):

```properties
clusters = local, cloud
local.bootstrap.servers = kafka:9092
cloud.bootstrap.servers = <broker>:9092
cloud.security.protocol = SASL_SSL
cloud.sasl.mechanism = PLAIN
cloud.sasl.jaas.config = org.apache.kafka.common.security.plain.PlainLoginModule required username="<api key>" password="<api secret>";

local->cloud.enabled = true
local->cloud.topics = orders, payments, customers
cloud->local.enabled = false

# keep topic names (default would be "local.orders")
replication.policy.class = org.apache.kafka.connect.mirror.IdentityReplicationPolicy
offset-syncs.topic.location = target
replication.factor = 3
checkpoints.topic.replication.factor = 3
heartbeats.topic.replication.factor = 3
offset-syncs.topic.replication.factor = 3
config.storage.replication.factor = 3
offset.storage.replication.factor = 3
status.storage.replication.factor = 3
sync.topic.acls.enabled = false
```

Run it next to DataSim:

```powershell
docker run -d --name datasim-mm2 --network datasim-net -v ${PWD}/mm2.properties:/mm2.properties apache/kafka:3.9.1 /opt/kafka/bin/connect-mirror-maker.sh /mm2.properties
docker logs -f datasim-mm2
```

It keeps copying new messages until you `docker rm -f datasim-mm2`. Use `local->cloud.topics = .*` for every topic.

- **Amazon MSK:** SASL/SCRAM: `cloud.sasl.mechanism = SCRAM-SHA-512` and `ScramLoginModule`. IAM auth needs the `aws-msk-iam-auth` jar on the classpath.
- **Azure Event Hubs:** bootstrap `<namespace>.servicebus.windows.net:9093`, `PLAIN`, username `$ConnectionString`, password the connection string.
- **Another local or on-prem Kafka:** drop the `security`/`sasl` lines and set the replication factors to what that cluster has.

#### c) Live into S3, Snowflake, BigQuery, Elasticsearch...: Kafka Connect

Add a Kafka Connect worker to DataSim's network. Save as `connect-compose.yml` next to `docker-compose.yml`:

```yaml
services:
  connect:
    image: confluentinc/cp-kafka-connect:7.9.0
    container_name: datasim-connect
    ports: ["8083:8083"]
    environment:
      CONNECT_BOOTSTRAP_SERVERS: kafka:9092
      CONNECT_REST_ADVERTISED_HOST_NAME: connect
      CONNECT_GROUP_ID: datasim-connect
      CONNECT_CONFIG_STORAGE_TOPIC: _connect-configs
      CONNECT_OFFSET_STORAGE_TOPIC: _connect-offsets
      CONNECT_STATUS_STORAGE_TOPIC: _connect-status
      CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_STATUS_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_KEY_CONVERTER: org.apache.kafka.connect.storage.StringConverter
      CONNECT_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"   # DataSim sends plain JSON
      CONNECT_PLUGIN_PATH: /usr/share/java,/usr/share/confluent-hub-components
    command: >
      bash -c "confluent-hub install --no-prompt confluentinc/kafka-connect-s3:latest &&
               /etc/confluent/docker/run"
    networks: [datasim-net]
networks:
  datasim-net:
    external: true
```

```powershell
docker compose -f connect-compose.yml up -d
```

Then register a connector, for example topics to S3 as JSON files (`orders-to-s3.json`):

```json
{
  "name": "orders-to-s3",
  "config": {
    "connector.class": "io.confluent.connect.s3.S3SinkConnector",
    "topics": "orders,payments",
    "s3.bucket.name": "<bucket>",
    "s3.region": "<region>",
    "aws.access.key.id": "<access key>",
    "aws.secret.access.key": "<secret key>",
    "storage.class": "io.confluent.connect.s3.storage.S3Storage",
    "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
    "flush.size": "1000"
  }
}
```

```powershell
curl.exe -X POST -H "Content-Type: application/json" --data @orders-to-s3.json http://localhost:8083/connectors
curl.exe http://localhost:8083/connectors/orders-to-s3/status
```

(`curl.exe`, not `curl`, in Windows PowerShell.) Other sinks work the same way: install the plugin in the `command:` line, then register its config.

| Target | Plugin (`confluent-hub install --no-prompt ...`) | Note |
|---|---|---|
| Snowflake | `snowflakeinc/snowflake-kafka-connector:latest` | accepts DataSim's plain JSON |
| BigQuery | `wepay/kafka-connect-bigquery:latest` | set `autoCreateTables=true` |
| Elasticsearch / OpenSearch | `confluentinc/kafka-connect-elasticsearch:latest` | set `schema.ignore=true`, `key.ignore=true` |
| Another database (JDBC) | `confluentinc/kafka-connect-jdbc:latest` | needs records with a schema, which plain JSON lacks. Easier: send the data to Postgres with DataSim and use 5.1, or use Spark / Flink (section 2) |
| GCS, Azure Blob | Confluent's GCS / Azure Blob sink | commercial license after a 30-day trial |

#### d) Python bridge, to anything

```python
import json
import pandas as pd
from confluent_kafka import Consumer

c = Consumer({"bootstrap.servers": "localhost:9094", "group.id": "export", "auto.offset.reset": "earliest"})
c.subscribe(["orders"])
batch, part = [], 0
while True:
    msg = c.poll(5.0)
    if msg is None:                # nothing new for 5 s: flush and stop
        break
    if msg.error():
        continue
    batch.append(json.loads(msg.value()))
    if len(batch) >= 50_000:
        pd.DataFrame(batch).to_parquet(f"orders-{part:04}.parquet"); batch, part = [], part + 1
if batch:
    pd.DataFrame(batch).to_parquet(f"orders-{part:04}.parquet")
c.close()
```

Replace `to_parquet` with whatever the target takes: `to_gbq`, `to_sql`, an HTTP API, a cloud SDK upload. Spark and Flink (section 2 c and d) do the same at scale and can write Delta Lake or Iceberg tables in cloud storage.

---

## 6. Troubleshooting

| Problem | Fix |
|---|---|
| Port 5432 is already in use (a local PostgreSQL is installed) | In `docker-compose.yml`, change the postgres port to `"5433:5432"`, then run `docker compose up -d`. Connect to `localhost:5433` from your machine. Inside Docker it stays `postgres:5432`. |
| Port 9094 is already in use | Change it in **both** places: the kafka `ports` (`"9095:9095"`) and the `EXTERNAL://` entries in `KAFKA_LISTENERS` and `KAFKA_ADVERTISED_LISTENERS`. Then connect to `localhost:9095`. |
| A Kafka client connects but then hangs or times out | It's probably running in a container and using `localhost:9094`. Use `kafka:9092` on the `datasim-net` network (section 2e). |
| Topic or table is missing | The destination isn't turned on for that project (⚙ Settings → Destinations), or the run hasn't reached that node yet. The run's **Logs** tab says which. |
| Want to connect from another computer on your network | Replace `localhost` in `KAFKA_ADVERTISED_LISTENERS` (`EXTERNAL://<your PC's IP>:9094`) and open ports 9094 and 5432 in Windows Firewall. Only do this on a trusted network: there is no authentication. |
