# Uber Real-Time Data Engineering Project (Azure + Databricks)


An end-to-end data platform for Uber-style ride data. It combines **batch** ingestion (historical rides and lookup tables) with **real-time streaming** (rides booked live through a web app). Both land in a **medallion lakehouse** on Azure Databricks and finish as a **star schema** (dimensions + fact) ready for analytics.

For a concept-by-concept explanation with interview notes, see [STUDY_GUIDE.md](STUDY_GUIDE.md).

## Architecture

```
 BATCH PATH                                   STREAMING PATH
 ----------                                   --------------
 GitHub vs-code/Data/*.json                   FastAPI app (vs-code/api.py)
        |  HTTP                                      |  Faker ride -> JSON
        v                                            v
 Azure Data Factory  (azure/)                 Azure Event Hubs  uberevents0/ubertopic
  Lookup -> ForEach -> Copy                          |  Kafka protocol (SASL_SSL :9093)
        v                                            |
 ADLS Gen2 uberstorageacc02 / raw/ingestion          |
        |  bronze_adls notebook (SAS token)          |
        v                                            v
 +------- Azure Databricks, Unity Catalog: uber.bronze | uber.silver | uber.gold -------+
 |  bulk_rides, map_* (Delta)                rides_raw (streaming table)               |
 |          \                                   /                                       |
 |           +-----> stg_rides  (2 append flows: bulk + stream) <----+                  |
 |                        |  + map_vehicle_makes/types, map_payment_methods             |
 |                        v                                                             |
 |                   silver_obt  (One Big Table, watermark 100 s)                       |
 |                        |   AUTO CDC (SCD 1 / SCD 2)                                  |
 |                        v                                                             |
 |   dim_passenger  dim_driver  dim_vehcile  dim_payment  dim_booking                   |
 |   dim_pickup  dim_location (SCD2, from map_cities)  ->  fact_rides                   |
 +--------------------------------------------------------------------------------------+
```

## Repository layout

| Folder | What it is | Details |
| --- | --- | --- |
| `vs-code/` | Local Python project: the ride booking web app and event producer. `data.py` generates fake rides (Faker), `connection.py` sends them to Event Hubs, `api.py` is a FastAPI app with `/` and `/book`; `Data/` holds the batch JSON files ADF downloads. | `vs-code/README.md` |
| `azure/` | Azure Data Factory `adf-uberproject02` saved as JSON through ADF Git integration: linked services, datasets and the `HTTP_to_adls` pipeline. | [azure/README.md](azure/README.md) |
| `adb-uber/` | Azure Databricks notebooks and the Lakeflow Spark Declarative Pipeline `uber_rides_ingestion` (bronze in `uber.bronze`, silver in `uber.silver`, star schema in `uber.gold`). | [adb-uber/README.md](adb-uber/README.md) |

## Tech stack

* **Python, FastAPI, Faker** - ride booking app and synthetic data
* **Azure Event Hubs** (Kafka endpoint) - real-time event ingestion
* **Azure Data Factory** - metadata-driven batch copy (HTTP to ADLS)
* **Azure Data Lake Storage Gen2** - raw landing zone
* **Azure Databricks** - Unity Catalog, Delta Lake, Spark Structured Streaming
* **Lakeflow Spark Declarative Pipelines** - streaming tables, append flows, AUTO CDC (SCD 1/2)
* **Jinja2** - generating the OBT join SQL from a config
* **Databricks secret scope** `uber` - Event Hubs connection string and SAS token
* **Git / GitHub** - Databricks Git folder (branch `feature/uber-rides-ingestion`), ADF publish branch `adf_publish`

## Medallion layers

| Layer | Schema | Tables |
| --- | --- | --- |
| Bronze (raw) | `uber.bronze` | `rides_raw`, `bulk_rides`, `map_*` |
| Silver (cleaned, enriched) | `uber.silver` | `stg_rides`, `silver_obt` |
| Gold (star schema) | `uber.gold` | `dim_passenger`, `dim_driver`, `dim_vehcile`, `dim_payment`, `dim_booking`, `dim_pickup`, `dim_location`, `fact_rides` |

## End-to-end run order

1. **Batch landing:** run ADF pipeline `HTTP_to_adls` -> files in `raw/ingestion/`.
2. **Bronze batch tables:** run notebook `adb-uber/bronze_adls` -> `uber.bronze.bulk_rides`, `uber.bronze.map_*`.
3. **Live events (optional):** in `vs-code/`, create a `.env` with `CONNECTION_STRING` and `EVENT_HUBNAME`, run `python api.py`, open `http://localhost:8000` and book rides.
4. **Lakehouse:** run the `uber_rides_ingestion` pipeline -> `uber.bronze.rides_raw`, `uber.silver.stg_rides`, `uber.silver.silver_obt`, all `uber.gold.dim_*` tables and `uber.gold.fact_rides`.

## Example query

```sql
SELECT l.city, l.region, COUNT(*) AS rides, ROUND(SUM(f.total_fare), 2) AS revenue
FROM uber.gold.fact_rides f
JOIN uber.gold.dim_location l
  ON f.pickup_city_id = l.city_id AND l.__END_AT IS NULL
GROUP BY l.city, l.region
ORDER BY revenue DESC;
```

## Security

* No keys in code or in Git (GitHub push protection is on).
* Databricks reads secrets with `dbutils.secrets.get(scope='uber', ...)`.
* The local app reads secrets from `.env` (git-ignored).
* ADF stores its ADLS credential encrypted inside the factory.

## Status and next steps

* Re-key `dim_pickup` on `pickup_location_id`.
* The SAS token `storage-sas-token` expires on 2026-12-21; rotate it (or switch to a Unity Catalog external location with a managed identity).
