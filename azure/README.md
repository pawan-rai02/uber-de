# azure/ - Azure Data Factory (ADF) definitions

This folder is the **Git-integrated source of the Azure Data Factory `adf-uberproject02`**. ADF writes every pipeline, dataset and linked service you build in its UI as a JSON file in this folder. Nothing in here is run by hand; ADF reads these files.

## What it does

It runs the **batch (historical / reference data) ingestion** for the project. A single pipeline, `HTTP_to_adls`, copies JSON files from this GitHub repository (`vs-code/Data/`) over HTTP into the Azure Data Lake Storage Gen2 account `uberstorageacc02`, container `raw`, folder `ingestion/`.

```
GitHub (raw.githubusercontent.com)            ADLS Gen2: uberstorageacc02
  pawan-rai02/uber-de/main/vs-code/Data/        raw/files_array.json   (list of files)
     bulk_rides.json            --HTTP GET-->   raw/ingestion/bulk_rides.json
     map_cities.json                            raw/ingestion/map_cities.json
     map_*.json                                 raw/ingestion/map_*.json
```

From there, the Databricks notebook `adb-uber/bronze_adls` loads the files into Delta tables in `uber.bronze`.

## Folder layout

| Path | ADF object | Purpose |
| --- | --- | --- |
| `factory/adf-uberproject02.json` | Factory | The data factory itself: region `eastasia`, system-assigned managed identity. |
| `linkedService/Http_LS.json` | Linked service (HttpServer) | Connection to `https://raw.githubusercontent.com/`, anonymous auth. |
| `linkedService/AzureDataLake_LS.json` | Linked service (AzureBlobFS) | Connection to `https://uberstorageacc02.dfs.core.windows.net/` (ADLS Gen2). The credential is encrypted by ADF, not stored in plain text. |
| `dataset/ds_files_array.json` | Dataset (JSON) | Points to `raw/files_array.json`, the list of files to copy. |
| `dataset/ds_github.json` | Dataset (JSON, parameterised) | Source file on GitHub. Relative URL = `pawan-rai02/uber-de/main/vs-code/Data/<p_file>.json`. |
| `dataset/ds_ingest.json` | Dataset (JSON, parameterised) | Sink file in ADLS: `raw/ingestion/<p_file>.json`. |
| `pipeline/HTTP_to_adls.json` | Pipeline | Lookup + ForEach + Copy (see below). |
| `publish_config.json` | Git config | ADF publishes the generated ARM templates to the `adf_publish` branch. |

## How the pipeline works (`HTTP_to_adls`)

1. **Lookup `files_array`** reads `raw/files_array.json` through `ds_files_array` with `firstRowOnly = false`, so its output is the full array, e.g. `[{"file":"map_cities"}, {"file":"bulk_rides"}, ...]`.
2. **ForEach `ForEachFile`** loops over `@activity('files_array').output.value`.
3. **Copy `HTTP_ingestion`** runs for each item:
   * source `ds_github` with `p_file = @item().file` (HTTP GET from GitHub)
   * sink `ds_ingest` with `p_file = @{item().file}.json` and writes to ADLS.

Adding a new file only needs a new entry in `files_array.json`. The pipeline is metadata-driven, so no pipeline change is required.

## Notes

* **Sink file name:** `ds_ingest` already appends `.json`, and the pipeline passes `@{item().file}.json`, so check the real file names in `raw/ingestion/` (they may end in `.json.json`). The Databricks notebook reads `raw/ingestion/<name>.json`.
* **Two copies of `files_array.json`:** ADF uses the copy in ADLS (`raw/files_array.json`), not `vs-code/files_array.json`. The repo copy lists `map_rides` and `map_types`, while the bronze tables are `bulk_rides` and `map_vehicle_types`, so keep the ADLS copy as the source of truth.
* Secrets are never stored in this folder. The ADLS credential is encrypted by ADF, and Databricks reads its SAS token from the secret scope `uber`.

## How to use

1. In ADF Studio, connect the factory to this repository (Manage > Git configuration), with this folder as the root.
2. Upload `files_array.json` to `raw/` in `uberstorageacc02`.
3. Debug or trigger `HTTP_to_adls`, then check `raw/ingestion/`.
4. Click **Publish**; ADF writes ARM templates to the `adf_publish` branch.
