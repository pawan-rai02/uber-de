# adb-uber/ - Azure Databricks code

This folder holds everything that runs on **Azure Databricks**: a notebook that loads batch files into the bronze layer, exploration notebooks, and the **Lakeflow Spark Declarative Pipeline (SDP)** `uber_rides_ingestion` that builds bronze, silver and the star schema (dimensions + fact).

Tables live in Unity Catalog catalog `uber`, one schema per medallion layer:

* `uber.bronze` - raw: `rides_raw`, `bulk_rides`, `map_*`
* `uber.silver` - cleaned and enriched: `stg_rides`, `silver_obt`
* `uber.gold` - star schema: `dim_*`, `fact_rides`

The pipeline's default schema is `bronze`; silver and gold tables use fully qualified names (e.g. `uber.gold.fact_rides`) in the source files.

## Contents

| Path | Type | What it does |
| --- | --- | --- |
| `bronze_adls` | Notebook | Reads the JSON files that ADF copied to `raw/ingestion/` in ADLS (`uberstorageacc02`) using a SAS token from the secret scope `uber`, and writes each one to a Delta table: `bulk_rides`, `map_cities`, `map_cancellation_reasons`, `map_payment_methods`, `map_ride_statuses`, `map_vehicle_makes`, `map_vehicle_types`. |
| `silver_obt` | Notebook | Development notebook: inspects `rides_raw`, derives the ride JSON schema, and uses a **Jinja2 template** driven by a config list to generate the One Big Table join SQL. The generated SQL became `transformations/silver_obt.sql`. |
| `uber_rides_ingestion/` | SDP pipeline root | Pipeline id `89a29958-294c-47b6-9923-e1893811968d`. |
| `uber_rides_ingestion/transformations/ingest.py` | SDP source | Streaming table `rides_raw`: reads Azure Event Hubs (`uberevents0` / `ubertopic`) through its **Kafka endpoint** (SASL_SSL, port 9093). The connection string comes from `dbutils.secrets.get('uber','eventhub-conn-str')`. |
| `uber_rides_ingestion/transformations/silver.py` | SDP source | Streaming table `stg_rides` with **two append flows**: `rides_bulk` (historical rides from `bulk_rides`) and `rides_stream` (live rides parsed from `rides_raw` with `from_json` and an explicit schema). Both cast `booking_timestamp` to TIMESTAMP. |
| `uber_rides_ingestion/transformations/silver_obt.sql` | SDP source | Streaming table `silver_obt`: `stg_rides` (with a 100-second watermark on `booking_timestamp`) LEFT JOINed to `map_vehicle_makes`, `map_vehicle_types` and `map_payment_methods`. |
| `uber_rides_ingestion/transformations/model.py` | SDP source | Star schema built with **AUTO CDC** flows (see below). |
| `uber_rides_ingestion/explorations/sample_notebook` | Notebook | Ad-hoc checks: test Kafka read, preview `uber.silver.stg_rides`, `uber.silver.silver_obt`, `uber.gold.dim_booking`. Not part of the pipeline. |

## Data flow

```
ADLS raw/ingestion/*.json --(bronze_adls notebook)--> bulk_rides, map_* (Delta, batch)

Event Hubs (Kafka) --> rides_raw  (streaming table, raw JSON string)
                          |
bulk_rides ---------------+--> stg_rides  (2 append flows, typed columns)
                                   |
             map_vehicle_makes ----+
             map_vehicle_types ----+--> silver_obt (One Big Table)
             map_payment_methods --+          |
                                              v
         dim_passenger, dim_driver, dim_vehcile, dim_payment,
         dim_booking, dim_pickup, dim_location (from map_cities), fact_rides
```

## Star schema (`model.py`)

Each table = a `@dp.view` that selects columns from the stream + `dp.create_streaming_table` + `dp.create_auto_cdc_flow`.

| Table | Source | Key | sequence_by | SCD |
| --- | --- | --- | --- | --- |
| `dim_passenger` | `silver_obt` | `passenger_id` | `passenger_id` | 1 |
| `dim_driver` | `silver_obt` | `driver_id` | `driver_id` | 1 |
| `dim_vehcile` | `silver_obt` | `vehicle_id` | `vehicle_id` | 1 |
| `dim_payment` | `silver_obt` | `payment_method_id` | `payment_method_id` | 1 |
| `dim_booking` | `silver_obt` | `ride_id` | `ride_id` | 1 |
| `dim_pickup` | `silver_obt` | `pickup_city_id` | `pickup_city_id` | 1 |
| `dim_location` | `uber.bronze.map_cities` | `city_id` | `updated_at` | 2 (`__START_AT` / `__END_AT`) |
| `fact_rides` | `silver_obt` | `ride_id` | `booking_timestamp` | 1 |

`fact_rides` has one row per ride: foreign keys (passenger, driver, vehicle, payment method, ride status, cancellation reason, pickup/dropoff city and location, vehicle type/make), `booking_timestamp`, and measures (distance, duration, base/distance/time fare, surge multiplier, subtotal, tip, total fare, rating).

Join `uber.gold.fact_rides.pickup_city_id` / `dropoff_city_id` to `uber.gold.dim_location.city_id` (filter `__END_AT IS NULL` for the current version).

## Known issues

* `dim_pickup` is keyed on `pickup_city_id`, so the 2,000 pickup locations collapse to 10 rows. Key it on `pickup_location_id` to keep every pickup address.
* Using the business key as `sequence_by` (most dims) means there is no real ordering of changes; a timestamp column is better.
* `dim_vehcile` is a typo of `dim_vehicle`; renaming it needs a full refresh of that table.
* Changing the SCD type of a table needs a full refresh of that table.

## Secrets

Secret scope `uber`:
* `eventhub-conn-str` - Event Hubs connection string (used by `ingest.py`, `sample_notebook`)
* `storage-sas-token` - SAS token for the `raw` container (used by `bronze_adls`)

Never hard-code keys: GitHub push protection is enabled on this repo.

## How to run

1. Run the ADF pipeline `HTTP_to_adls` (see `../azure/README.md`).
2. Run the `bronze_adls` notebook to create `bulk_rides` and the `map_*` tables.
3. Start sending live rides with the FastAPI app in `../vs-code` (optional).
4. Run the `uber_rides_ingestion` pipeline (regular update; use full refresh only to rebuild from scratch).
