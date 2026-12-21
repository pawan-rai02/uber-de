# Complete Study Guide - Uber Real-Time Data Engineering Project

## Resume bullet points

Every number and tool below is taken from this project's code and the checks run on its tables. Use them as written or trim to fit.

* Designed and built an end-to-end **real-time and batch data pipeline** on **Microsoft Azure** and **Azure Databricks**, combining live ride events from **Azure Event Hubs** with historical data in **ADLS Gen2** using a **Medallion Architecture** (Bronze, Silver, Gold) on **Delta Lake** and **Unity Catalog**.
* Built a streaming ingestion layer with **Spark Structured Streaming** that reads **Azure Event Hubs** through its **Kafka** endpoint (SASL_SSL), parses JSON events against an explicit **PySpark StructType** schema, and caps each micro-batch at 10,000 offsets.
* Developed a **metadata-driven Azure Data Factory (ADF)** pipeline (Lookup, ForEach, parameterised Copy activity) that ingests 7 JSON source files from GitHub over HTTP into **ADLS Gen2**, so a new source needs only a config entry, with ADF **Git integration** and ARM-template publishing.
* Implemented a **Lakeflow Spark Declarative Pipeline** with **streaming tables** and two **append flows** that merge batch backfill and live events into one staging table, plus a **One Big Table (OBT)** using stream-static joins, a 100-second **watermark** and SQL generated from a config with **Jinja2**.
* Modeled a **star schema** (**dimensional modeling**) of 7 dimension tables and a ride-level fact table using **AUTO CDC (APPLY CHANGES)** with **SCD Type 1** and **SCD Type 2** history tracking (`__START_AT` / `__END_AT`) for location data.
* Validated data quality with **SQL** reconciliation checks: confirmed one row per ride (2,000 of 2,000 unique keys), matched total fare between Silver and Gold (246,064.96), and found zero orphan foreign keys across all dimensions.
* Built a **Python FastAPI** booking service that generates synthetic rides with **Faker** and publishes them to **Event Hubs**, and secured every credential with **Databricks secret scopes** and `.env` files under **GitHub** push protection, with no keys in source control.

**ATS keywords covered:** Azure, Azure Databricks, Azure Data Factory, ADLS Gen2, Azure Event Hubs, Apache Kafka, Apache Spark, PySpark, Spark Structured Streaming, Delta Lake, Lakeflow Spark Declarative Pipelines, Unity Catalog, Medallion Architecture, ETL/ELT, real-time streaming, batch processing, CDC, SCD Type 1/2, star schema, dimensional modeling, data modeling, SQL, Python, FastAPI, Jinja2, data quality, Git, CI/CD (ARM templates).

---

This guide explains every concept and service used in this project: **what it is**, **why it exists**, **how it works** (with examples), and **exactly what it does in this project**. Each section ends with an **Interview angle** so you can explain it fluently.

## Table of contents

1. The big picture
2. Medallion architecture
3. Batch vs streaming (and why we use both)
4. Synthetic data with Faker and the FastAPI producer
5. Azure Event Hubs and the Kafka protocol
6. Azure Data Lake Storage Gen2
7. Azure Data Factory
8. Authentication: SAS tokens, managed identity, secret scopes
9. Azure Databricks and Unity Catalog
10. Delta Lake
11. Spark Structured Streaming
12. Lakeflow Spark Declarative Pipelines (SDP)
13. Parsing JSON with an explicit schema
14. Append flows: merging batch and streaming into one table
15. Joins in streaming and watermarks
16. One Big Table (OBT) and Jinja2 SQL generation
17. Dimensional modeling: star schema, facts, dimensions, grain
18. Slowly Changing Dimensions (SCD Type 1 and 2)
19. AUTO CDC flows
20. Refresh types: update, full refresh, dry run
21. Data validation and reconciliation
22. Git, branching and secrets hygiene
23. Rapid-fire interview questions

---

## 1. The big picture

**What:** An end-to-end lakehouse for ride-hailing data. Historical rides and lookup tables arrive in **batch**; new rides arrive in **real time**. Both are combined, cleaned, enriched and modeled into a **star schema** for analytics.

**Flow in one line:**
FastAPI app -> Event Hubs -> Databricks streaming (bronze) ; GitHub -> ADF -> ADLS -> Databricks batch (bronze) ; bronze -> `stg_rides` -> `silver_obt` -> dimensions + `fact_rides`.

**Interview angle:** "I built a hybrid batch + streaming pipeline on Azure. ADF lands reference and historical data in ADLS, Event Hubs carries live booking events, and a Lakeflow Declarative Pipeline on Databricks unifies both streams into a medallion lakehouse, ending in a star schema with SCD Type 1 and Type 2 dimensions built through AUTO CDC."

---

## 2. Medallion architecture

**What:** A layering pattern for a lakehouse:
* **Bronze** - raw data, as close to the source as possible (append-only, replayable).
* **Silver** - cleaned, typed, deduplicated, joined/enriched data.
* **Gold** - business-level models (star schemas, aggregates) for BI and ML.

**Why:** Each layer has one job, so bugs are isolated, raw data can always be re-processed, and consumers get stable, trusted tables.

**How (example):** a Kafka message `value` (binary) -> bronze stores it as a string -> silver parses it into typed columns -> gold counts revenue per city.

**In this project:**
* Bronze: `rides_raw` (raw Kafka events), `bulk_rides`, `map_*` tables.
* Silver: `stg_rides` (typed rides from both sources), `silver_obt` (enriched One Big Table).
* Gold: `dim_*` tables and `fact_rides`.
* Each layer has its own Unity Catalog schema: `uber.bronze`, `uber.silver`, `uber.gold`. One pipeline writes to all three by using fully qualified table names (e.g. `dp.create_streaming_table('uber.gold.fact_rides')`).

**Interview angle:** "Bronze is my replay buffer, silver is my single source of truth for rides, gold is what analysts query. If parsing logic changes, I re-process from bronze without touching the source systems."

---

## 3. Batch vs streaming

**What:**
* **Batch** processes a bounded dataset (a file, a day of data) in one go.
* **Streaming** processes an unbounded dataset continuously or in micro-batches as events arrive.

**Why both:** History and reference data (cities, vehicle types, past rides) exist as files; new bookings happen live. Real systems almost always have both.

**How:** Spark uses the same DataFrame API for both: `spark.read` (batch) vs `spark.readStream` (streaming).

**In this project:** batch = ADF + `bronze_adls` notebook; streaming = Event Hubs -> `rides_raw`. They meet in `stg_rides` through two append flows (section 14). This is close to a **Kappa-style** design: once the batch history is loaded, everything downstream is processed as a stream.

**Interview angle:** "Instead of a Lambda architecture with two separate code paths, I backfilled history as one more streaming source into the same table, so there is one silver table and one set of transformations."

---

## 4. Synthetic data with Faker and the FastAPI producer

**What:**
* **Faker** is a Python library that generates realistic fake data (names, emails, phone numbers, addresses).
* **FastAPI** is a Python web framework for building APIs; **Uvicorn** is the server that runs it; **Jinja2Templates** renders HTML pages.

**Why:** Real Uber data is not available, so we generate realistic events and simulate a booking front-end.

**How (in `vs-code/`):**
* `data.py` - `generate_uber_ride_confirmation()` returns one ride as a dict (ids, passenger, driver, vehicle, pickup/dropoff, fares, timestamps).
* `connection.py` - `send_to_event_hub(ride)` serialises it with `json.dumps` and sends it with `EventHubProducerClient` (`create_batch` -> `add` -> `send_batch`). Connection string and hub name come from a `.env` file through `python-dotenv`.
* `api.py` - `GET /` shows the booking page; `GET /book` generates a ride, sends it to Event Hubs and shows a confirmation page.

**Example:** opening `http://localhost:8000/book` sends one JSON event like `{"ride_id": "...", "pickup_city_id": 3, "total_fare": 24.5, ...}`.

**Interview angle:** "The producer is a FastAPI app; every click on 'Book' publishes one ride event to Event Hubs. Secrets are loaded from `.env`, which is git-ignored."

---

## 5. Azure Event Hubs and the Kafka protocol

**What:** Azure Event Hubs is a fully managed, partitioned event-ingestion service (millions of events per second). A **namespace** contains **event hubs** (similar to Kafka **topics**). Event Hubs exposes an **Apache Kafka-compatible endpoint**, so any Kafka client can read and write without running Kafka.

**Key concepts:**
* **Partitions** - ordered, append-only logs; parallelism unit.
* **Offsets** - position of a consumer in a partition.
* **Retention** - how long events are kept (so consumers can replay).
* **Consumer groups** - independent readers of the same stream.

**How Spark connects (from `ingest.py`):**

```python
KAFKA_OPTIONS = {
  "kafka.bootstrap.servers": "uberevents0.servicebus.windows.net:9093",
  "subscribe": "ubertopic",
  "kafka.sasl.mechanism": "PLAIN",
  "kafka.security.protocol": "SASL_SSL",
  "kafka.sasl.jaas.config": '... PlainLoginModule required username="$ConnectionString" password="<conn str>";',
  "startingOffsets": "earliest",
  "maxOffsetsPerTrigger": 10000,
  "failOnDataLoss": "true"
}
```

* Port **9093** + **SASL_SSL** = encrypted, authenticated Kafka connection.
* Username is the literal `$ConnectionString`; password is the Event Hubs connection string.
* `startingOffsets = earliest` - on first start, read everything still retained.
* `maxOffsetsPerTrigger` - cap events per micro-batch (back-pressure).
* `failOnDataLoss = true` - fail if offsets were deleted before being read, instead of silently skipping data.

**In this project:** namespace `uberevents0`, hub `ubertopic`. `rides_raw` reads it and casts the binary `value` to a string column `rides`.

**Gotcha we hit:** passing a `{{secrets/...}}` reference through pipeline config into `spark.conf.get` caused a Kafka SASL format error; reading the secret with `dbutils.secrets.get` inside the code fixed it.

**Interview angle:** "I used Event Hubs' Kafka endpoint so Spark's native Kafka source works unchanged; I could swap in Confluent or MSK by changing only bootstrap servers and auth."

---

## 6. Azure Data Lake Storage Gen2 (ADLS)

**What:** Azure Blob Storage with a **hierarchical namespace** (real folders, atomic renames, POSIX-like ACLs), designed for analytics.

**Endpoints:** `https://<account>.dfs.core.windows.net` (Data Lake API, used by ADF) and `https://<account>.blob.core.windows.net` (Blob API, used by the notebook).

**Why:** Cheap, scalable landing zone for files that any engine (ADF, Spark, Synapse) can read.

**In this project:** account `uberstorageacc02`, container `raw`:
* `raw/files_array.json` - list of files for ADF to copy.
* `raw/ingestion/*.json` - landed files (`bulk_rides`, `map_cities`, ...).

**Interview angle:** "ADLS Gen2 is my raw landing zone; the hierarchical namespace makes directory operations atomic and fast, which matters for Spark."

---

## 7. Azure Data Factory (ADF)

**What:** Azure's managed, low-code ETL/orchestration service. You build **pipelines** of **activities** that move and transform data.

**Building blocks:**

| Concept | Meaning | In this project |
| --- | --- | --- |
| Linked service | A connection (like a connection string) | `Http_LS` (GitHub raw), `AzureDataLake_LS` (ADLS) |
| Dataset | A named pointer to data through a linked service | `ds_files_array`, `ds_github`, `ds_ingest` |
| Parameter | Makes a dataset/pipeline reusable | `p_file` on `ds_github` and `ds_ingest` |
| Activity | One step | Lookup, ForEach, Copy |
| Expression | Dynamic value, `@...` syntax | `@item().file`, `@activity('files_array').output.value` |
| Integration runtime | Compute that runs activities | Default Azure IR |

**How the pipeline `HTTP_to_adls` works:**
1. **Lookup** reads `raw/files_array.json` (`firstRowOnly = false`) -> returns an array.
2. **ForEach** iterates over that array.
3. **Copy** (inside ForEach): source = `ds_github` with relative URL `@concat('pawan-rai02/uber-de/main/vs-code/Data/', dataset().p_file, '.json')`; sink = `ds_ingest` -> `raw/ingestion/<file>.json`.

**Why metadata-driven:** adding a new source file means adding one line to `files_array.json`; no pipeline change, no redeploy.

**Git integration:** ADF saves every object as JSON in the repo (`azure/` folder). **Publish** generates ARM templates into the `adf_publish` branch (`publish_config.json`), which is what CI/CD deploys to other environments.

**Interview angle:** "I built a metadata-driven ADF pipeline: Lookup reads a control file, ForEach fans out, and one parameterised Copy activity handles every file. ADF is Git-integrated, and publish produces ARM templates for promotion to higher environments."

---

## 8. Authentication: SAS tokens, managed identity, secret scopes

**SAS (Shared Access Signature) token:** a signed query string appended to a storage URL that grants limited permissions (read/list) for a limited time. Example: `https://acc.blob.core.windows.net/raw/ingestion/map_cities.json?sv=...&sig=...`.
* Pros: simple. Cons: anyone holding it has access until it expires; must be rotated.
* In this project: `storage-sas-token`, used by `bronze_adls` with pandas `read_json`. It expires 2026-12-21.

**Managed identity:** an Azure AD identity that Azure creates for a resource (ADF here has a **system-assigned** identity). Grant it a role (e.g. Storage Blob Data Contributor) and no secret is needed at all.

**Databricks secret scope:** an encrypted key/value store. Code reads values with `dbutils.secrets.get(scope, key)`; values are redacted in notebook output.
* Scope `uber`: `eventhub-conn-str`, `storage-sas-token`.

**Best practice upgrade:** replace the SAS token with a Unity Catalog **storage credential** (backed by an Azure managed identity / access connector) and an **external location**, then read with Spark directly.

**Interview angle:** "No secret is in code or Git. Databricks reads from a secret scope; ADF's credential is encrypted in the factory. The next step is managed identities everywhere so there's nothing to rotate."

---

## 9. Azure Databricks and Unity Catalog

**Azure Databricks:** a managed Apache Spark platform on Azure with notebooks, jobs, pipelines, SQL warehouses and serverless compute.

**Unity Catalog (UC):** Databricks' governance layer: one place for permissions, lineage, auditing and discovery.
* **Three-level namespace:** `catalog.schema.table` -> `uber.gold.fact_rides`. Schemas map to medallion layers: `uber.bronze`, `uber.silver`, `uber.gold`.
* **Managed tables:** UC manages storage and lifecycle (e.g. `map_cities` is MANAGED).
* **Volumes:** governed file storage, e.g. `/Volumes/uber/bronze/my_volume/` used for a streaming checkpoint in `sample_notebook`.
* **Grants:** `GRANT SELECT ON SCHEMA uber.gold TO analysts` - analysts see only the gold layer.

**Interview angle:** "Each medallion layer is its own UC schema, so I can grant analysts the gold schema only, while lineage from Event Hubs to `uber.gold.fact_rides` and auditing come for free."

---

## 10. Delta Lake

**What:** an open table format: Parquet files + a **transaction log** (`_delta_log`).

**What it gives you:**
* **ACID transactions** - concurrent readers and writers never see partial data.
* **Schema enforcement and evolution** - e.g. `option('overwriteSchema','true')` in `bronze_adls`.
* **Time travel** - `SELECT * FROM t VERSION AS OF 3`.
* **MERGE / UPDATE / DELETE** - needed for CDC and SCD.
* **Streaming source and sink** - a Delta table can be read with `readStream`.

**In this project:** every table is Delta. `bronze_adls` writes with `mode('overwrite')`; streaming tables are Delta tables maintained by the pipeline.

**Interview angle:** "Delta's transaction log is what makes a data lake behave like a database: ACID, upserts for SCD, and time travel for debugging."

---

## 11. Spark Structured Streaming

**What:** Spark's streaming engine. A stream is treated as an **unbounded table**; each **micro-batch** processes new rows incrementally.

**Key ideas:**
* **Source / sink:** Kafka -> Delta, Delta -> Delta.
* **Checkpoint:** stores offsets and state so a restarted query continues exactly where it stopped (exactly-once with Delta sinks). Example: `display(df, checkpointLocation='/Volumes/uber/bronze/my_volume/volume_folder/')`.
* **Triggers:** how often micro-batches run (continuous, every N seconds, or `availableNow` for batch-style).
* **Output modes:** append, update, complete.

**Example:**

```python
df = spark.readStream.format("kafka").options(**KAFKA_OPTIONS).load()
df = df.withColumn("rides", df.value.cast("string"))
```

**In this project:** all pipeline tables are streaming. In SDP you don't write checkpoints yourself; the pipeline manages them.

**Interview angle:** "Structured Streaming gives exactly-once processing through checkpoints and idempotent Delta sinks; SDP manages those checkpoints for me."

---

## 12. Lakeflow Spark Declarative Pipelines (SDP)

**What:** a declarative framework on Databricks: you declare **what** tables should contain; the pipeline figures out order, dependencies, checkpoints, retries and infrastructure.

**Dataset types:**

| Type | Behaviour | In this project |
| --- | --- | --- |
| Streaming table | Incrementally processes new data only | `rides_raw`, `stg_rides`, `silver_obt`, all dims, `fact_rides` |
| Materialized view | Result of a query, recomputed (incrementally when possible) | not used |
| View (`@dp.view`) | Not stored; intermediate logic | `dim_*_view`, `fact_rides_view` |

**Syntax (Python):**

```python
from pyspark import pipelines as dp

@dp.table
def rides_raw():
    return spark.readStream.format("kafka").options(**KAFKA_OPTIONS).load()
```

**Syntax (SQL):** `CREATE OR REFRESH STREAMING TABLE silver_obt AS SELECT ... FROM STREAM(uber.bronze.stg_rides) ...`

**Why:** less code, automatic dependency graph (DAG), built-in data quality (expectations), lineage, and CDC support.

**Interview angle:** "I declared tables, not jobs. The pipeline builds the DAG from table references, so `fact_rides` automatically runs after `silver_obt`, which runs after `stg_rides`."

---

## 13. Parsing JSON with an explicit schema

**What:** Kafka messages are strings; `from_json(col, schema)` turns them into a struct of typed columns.

**Why explicit schema:** schema inference on a stream is unreliable and slow; an explicit `StructType` is fast, stable and documents the contract.

**How we built it:** in the `silver_obt` notebook we read `bulk_rides` (same shape as stream events), printed `df.schema`, and pasted it into `silver.py` as `rides_schema`.

```python
df_parsed = df.withColumn("parsed_rides", from_json(col("rides"), rides_schema))
df_result = df_parsed.select("parsed_rides.*")
```

**Type casting:** timestamps arrive as strings, so `booking_timestamp` is cast to `TimestampType()` in both flows; otherwise watermarks and the union would fail.

**Interview angle:** "I derived the event schema from the batch history, enforced it on the stream with `from_json`, and cast timestamps so both sources share one schema."

---

## 14. Append flows: merging batch and streaming into one table

**What:** in SDP, several **append flows** can write into one streaming table. Each flow has its own checkpoint.

**How (`silver.py`):**

```python
dp.create_streaming_table("stg_rides")

@dp.append_flow(target="stg_rides")
def rides_bulk():   # historical rides
    return spark.readStream.table("bulk_rides")...

@dp.append_flow(target="stg_rides")
def rides_stream(): # live rides
    return spark.readStream.table("rides_raw")...
```

**Why not UNION:** each flow is independent: you can add or remove a source without reprocessing the others, and a one-time backfill flow doesn't need to keep running.

**Interview angle:** "Two append flows feed `stg_rides`: one backfills history, one carries live events. Same target, separate checkpoints, so adding a third source is non-disruptive."

---

## 15. Joins in streaming and watermarks

**Stream-static join:** a stream joined to a regular table (`stg_rides` stream LEFT JOIN `map_vehicle_types`). Each micro-batch joins its new rows to the current version of the lookup table. No state is kept.

**Stream-stream join:** two streams joined; Spark must buffer rows waiting for matches, so it needs **watermarks** to know when to drop old state.

**Watermark:** "I accept events up to X late." Example:

```sql
FROM STREAM(uber.bronze.stg_rides)
  WATERMARK booking_timestamp DELAY OF INTERVAL 100 SECONDS stg_rides
```

Events arriving more than 100 s behind the max seen `booking_timestamp` can be dropped from stateful operations, which bounds memory.

**In this project:** `silver_obt` uses stream-static LEFT JOINs to `map_vehicle_makes`, `map_vehicle_types`, `map_payment_methods`, with a 100-second watermark declared on the stream. For pure stream-static joins the watermark is not strictly required; it matters once you add stateful operations (deduplication, windowed aggregations, stream-stream joins).

**Gotcha:** in a stream-static join, if a lookup row changes later, rows already processed are **not** updated.

**Interview angle:** "Lookups are stream-static joins, so they're stateless and cheap. Watermarks bound state for stateful ops; I'd tune the delay to the real lateness distribution of events."

---

## 16. One Big Table (OBT) and Jinja2 SQL generation

**OBT:** a wide, denormalised table with the event plus all its lookup attributes. Easy to query, a good base for building dimensions.

**Jinja2:** a Python templating engine. We store joins as config and render SQL:

```python
jinja_config = [
  {"table": "uber.bronze.stg_rides stg_rides", "select": "stg_rides.*", "where": ""},
  {"table": "uber.bronze.map_vehicle_makes map_vehicle_makes",
   "select": "map_vehicle_makes.vehicle_make",
   "on": "stg_rides.vehicle_make_id = map_vehicle_makes.vehicle_make_id"},
]
```

The template loops over the config: first entry -> `FROM`, others -> `LEFT JOIN ... ON ...`, non-empty `where` -> `WHERE`. The output SQL became `silver_obt.sql`.

**Why:** adding a new lookup is a config change, not hand-written SQL; it's the same metadata-driven idea as ADF's `files_array.json`.

**Interview angle:** "I generated the OBT join with a Jinja template over a config list, so joins are data, not code; adding `map_payment_methods` was one config entry."

---

## 17. Dimensional modeling: star schema, facts, dimensions, grain

**Star schema:** one central **fact** table (events/measures) surrounded by **dimension** tables (descriptive context).

* **Fact:** numeric, additive measures + foreign keys. `fact_rides`: `total_fare`, `distance_miles`, `tip_amount`, ... + `passenger_id`, `driver_id`, `pickup_city_id`, ...
* **Dimension:** attributes you filter/group by. `dim_driver` (name, rating), `dim_location` (city, state, region).
* **Grain:** what one fact row means. Here: **one row per ride** (`ride_id`), verified as 2,000 rows = 2,000 distinct `ride_id`s.
* **Natural vs surrogate keys:** we use natural/business keys (`driver_id`). Classic Kimball uses integer surrogate keys, which become essential with SCD2 (to point at the right historical version).
* **Role-playing dimension:** `dim_location` is joined twice, as pickup city and dropoff city.
* **Degenerate dimension:** `ride_id` / `confirmation_number` - identifiers with no separate table.

**Example query:**

```sql
SELECT l.region, SUM(f.total_fare) AS revenue
FROM uber.gold.fact_rides f
JOIN uber.gold.dim_location l ON f.pickup_city_id = l.city_id AND l.__END_AT IS NULL
GROUP BY l.region;
```

**Design flaw found:** `dim_pickup` is keyed on `pickup_city_id`, so 2,000 pickup locations collapse to 10 rows. Its key should be `pickup_location_id` (the grain of the dimension must match what it describes).

**Interview angle:** "I always state the grain first. `fact_rides` is one row per ride; I reconciled its row count and total fare against silver, and checked there are no orphan foreign keys."

---

## 18. Slowly Changing Dimensions (SCD)

**Problem:** dimension attributes change (a driver's phone, a city's region). Do we keep history?

| Type | Behaviour | Example |
| --- | --- | --- |
| SCD 0 | Never change | birth date |
| **SCD 1** | Overwrite; keep only the latest value | driver phone fixed -> old value lost |
| **SCD 2** | Add a new row per change, with validity columns | city moves region -> both versions kept |
| SCD 3 | Extra column for previous value | `current_region`, `previous_region` |

**SCD 2 example (`dim_location`):**

| city_id | city | region | __START_AT | __END_AT |
| --- | --- | --- | --- | --- |
| 2 | Los Angelas | West | 2026-12-08 | 2027-01-05 |
| 2 | Los Angeles | West | 2027-01-05 | null |

`__END_AT IS NULL` = current row. For point-in-time joins: `fact.booking_timestamp >= __START_AT AND (fact.booking_timestamp < __END_AT OR __END_AT IS NULL)`.

**In this project:** all dims and `fact_rides` are SCD 1; `dim_location` is SCD 2.

**Interview angle:** "SCD1 when history doesn't matter (corrections), SCD2 when reporting must reflect the value at the time of the event. SCD2 lets me answer 'revenue by region as it was defined then'."

---

## 19. AUTO CDC flows

**CDC (Change Data Capture):** processing inserts/updates/deletes as a stream of changes.

**AUTO CDC** (formerly APPLY CHANGES) in SDP turns a change stream into SCD 1 or SCD 2 tables without hand-written MERGE logic, and correctly handles **out-of-order** events.

```python
dp.create_streaming_table("dim_location")
dp.create_auto_cdc_flow(
    target="dim_location",
    source="dim_location_view",
    keys=["city_id"],          # business key
    sequence_by="updated_at",  # which change is newer
    stored_as_scd_type=2,
)
```

* **keys** - identify a row (upsert key).
* **sequence_by** - orders changes for the same key; the highest value wins (SCD1) or becomes the current version (SCD2). It must increase with each real change, so a timestamp/version column is right. Using the key itself (as most dims here do) works for loading but gives no real ordering of updates.
* Optional: `apply_as_deletes`, `except_column_list`, `track_history_column_list`.

**Pattern used for every model table:** `@dp.view` (select columns from stream) -> `create_streaming_table` -> `create_auto_cdc_flow`.

**Constraint we hit:** changing `stored_as_scd_type` 1 -> 2 failed with `SCD_TYPE_CHANGE_NOT_ALLOWED`; a **full refresh of that one table** was required.

**Interview angle:** "AUTO CDC replaces fragile MERGE code: I declare keys, a sequencing column and the SCD type, and the engine handles upserts, late data and history."

---

## 20. Refresh types: update, full refresh, dry run

| Run type | What happens | When |
| --- | --- | --- |
| **Dry run** | Validates code and the DAG; writes nothing | after editing source files |
| **Update** (refresh) | Processes only new data since the last checkpoint | normal runs |
| **Full refresh** | Truncates tables, resets checkpoints, reprocesses all data | logic/schema changes that can't be incremental (e.g. SCD type change) |
| **Selective full refresh** | Full refresh of chosen tables only | we did it for `dim_location` |

**Risk:** a full refresh of a Kafka-fed table can only reload what Event Hubs still retains; older events are lost.

**Interview angle:** "I validate with a dry run, use incremental updates by default, and use selective full refresh only on tables that need it, because a full refresh of streaming bronze is bounded by source retention."

---

## 21. Data validation and reconciliation

Checks we actually ran on this project:
* **Grain / uniqueness:** `COUNT(*)` = `COUNT(DISTINCT ride_id)` in `silver_obt` and `fact_rides` (2,000 = 2,000).
* **Null keys:** zero nulls in all foreign keys.
* **Reconciliation:** `SUM(total_fare)` in `fact_rides` = `silver_obt` (246,064.96 both).
* **Referential integrity:** `LEFT ANTI JOIN` from fact to every dimension returned 0 orphans.
* **SCD 2 check:** `dim_location` has 10 rows, 10 keys, 10 current rows.

In production you'd encode these as **SDP expectations**, e.g. `@dp.expect_or_drop("valid_ride", "ride_id IS NOT NULL")`.

**Interview angle:** "Every model I build is reconciled against its source: row counts, a key measure total, and orphan-key checks."

---

## 22. Git, branching and secrets hygiene

* **Databricks Git folder:** `uber-de` is a Git folder; work happens on branch `feature/uber-rides-ingestion` and merges to `main` by pull request.
* **ADF Git integration:** `azure/` folder; publish branch `adf_publish` holds ARM templates.
* **GitHub push protection:** blocks pushes containing secrets, which is why every key lives in a secret scope or `.env`.
* **.gitignore:** `.env`, `.venv`, `__pycache__` are excluded.
* **CI/CD next step:** Declarative Automation Bundles (DABs) to deploy the pipeline and jobs across dev/prod.

**Interview angle:** "Code, pipeline definitions and ADF JSON are all in Git; secrets never are, and push protection enforces it."

---

## 23. Rapid-fire interview questions

* **Why Event Hubs and not Kafka?** Fully managed, Azure-native, and Kafka-compatible, so no broker ops and no code change for Spark.
* **How do you guarantee exactly-once?** Checkpointed offsets + transactional Delta writes; SDP manages checkpoints.
* **What if a late event arrives?** Stream-static joins still process it; stateful ops accept it within the watermark; AUTO CDC orders by `sequence_by`.
* **How would you add a new lookup table?** Add it to `files_array.json` (ADF), load it in `bronze_adls`, add one entry to the Jinja config / OBT join.
* **How do you reprocess after a bug?** Fix code, dry run, then selective full refresh of affected downstream tables; bronze stays intact.
* **SCD1 vs SCD2 storage cost?** SCD2 grows with every change; partition or cluster large SCD2 dims and use surrogate keys.
* **Why is OBT before the star schema?** One enriched, trusted silver table; every dimension and the fact are simple projections of it, so logic is not duplicated.
* **What would you improve?** Surrogate keys, timestamp-based `sequence_by` for all dims, `dim_pickup` keyed on location, expectations for data quality, managed identity instead of SAS, a scheduled job with alerts.
