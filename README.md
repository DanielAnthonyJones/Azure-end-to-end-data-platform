# Azure End-to-End Data Platform

Lakehouse, streaming, serving and MLOps on Azure, built on the Kaggle *Consumer Electronics Sales* dataset.

| | |
|---|---|
| Module | 6DATA006W Big Data Analytics, Coursework 2 |
| Student ID | w2086277 |
| Terminal digit (D₀) | 7 |
| Allocated track | **ODD** (consumer electronics) |
| Video demonstration | `< VIDEO LINK>` |

## Architecture

```mermaid
flowchart LR
    K[Kaggle CSV] --> B[(Bronze Delta)]
    B --> S[(Silver Delta<br/>partitioned by category)]
    S --> G[(Gold Delta)]
    S --> D[(Dim_ProductState<br/>SCD Type 2)]
    P[Async producer] --> EH[Event Hubs] --> ASA[Stream Analytics<br/>10 s tumbling window] --> SINK[(streaming-sink JSON)] --> F[Azure Function<br/>blob trigger]
    S --> C[(Cosmos DB<br/>/product_id)] --> ST[Streamlit app]
    S --> X[(ADX free cluster)]
    K --> ML[Azure ML AutoML]
    K --> LLM[Foundry gpt-4.1-mini] --> CS[Content Safety]
```

Bronze, Silver and Gold are Delta tables in ADLS Gen2 (`cw2dataw2086277`), written by local PySpark.

## Dataset

| | |
|---|---|
| Title | Predict Consumer Electronics Sales Dataset |
| Publisher | Rabie El Kharoua (Kaggle: `rabieelkharoua`) |
| Link | https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset |
| DOI | https://doi.org/10.34740/KAGGLE/DSV/8733281 |
| Version | 1 (not updated since upload) |
| Licence | CC BY 4.0 |
| Date accessed | 17/12/2026 |
| File | `consumer_electronics_sales_data.csv` |
| Rows / columns | 9,000 rows (excluding header), 9 columns |
| Synthetic? | Yes, synthetically generated for educational purposes |

Native columns: `ProductID` (unique, 5874–14873), `ProductCategory` (5 values), `ProductBrand` (5 values), `ProductPrice` (USD), `CustomerAge`, `CustomerGender` (0 = Male, 1 = Female), `PurchaseFrequency`, `CustomerSatisfaction` (1–5), `PurchaseIntent` (0/1).

Download:

```bash
uv run kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw
```

## Raw to Silver mapping

Takes place in `phase1_lakehouse/silver_transformations.py`. Native columns are kept with derived ones.

| Silver field | Source | Notes |
|---|---|---|
| `record_id` | `"r-"` + `ProductID` |  Unique ID |
| `product_id` | `ProductID` as string | Partition key for Cosmos DB |
| `category` | `ProductCategory` | Silver is partitioned by this |
| `primary_metric` | `ProductPrice` | USD |
| `secondary_metric` | `CustomerSatisfaction` | 1–5, cast to double |
| `target_label` | `PurchaseIntent` | Native label, 0/1 |
| `event_timestamp` | **Generated** | See below |
| `summary_context` | **Generated** | See below |
| `scd_value` | `ProductPrice` | Tracked by SCD Type 2 |
| `event_timestamp_is_synthetic`, `generated_columns` | Flags | Mark which fields are not source data |

Invalid rows and duplicate `product_id`s go to `silver/quarantine_consumer_electronics_sales` with a `rejection_reason` (0 rows in this dataset).

## Generated and synthetic data

Nothing below is source data. All of it is deterministic, so reruns give the same result.

| What | Rule | Where |
|---|---|---|
| `event_timestamp` | 2025-01-01 00:00 UTC + (ProductID − 5874) × 864 s| `silver_transformations.py` |
| `summary_context` | Template sentence: "`{category}` [`{brand}`] priced at `{price}` USD has a customer satisfaction rating of `{n}` out of 5." | `silver_transformations.py` |
| SCD Type 2 price changes | 500 products, ±5/10/15 % price change, seed 123, effective 2025-04-01 | `scd_type2.py` |
| Streaming events | `view` for every record; `cart` + `purchase` if PurchaseIntent = 1; `cart` only if intent 0 and satisfaction ≥ 3. `metric_value` = (satisfaction − 3) / 2; `latency_ms` simulated (Gaussian, mean 500, sd 250); seed 123; `event_origin` = "simulated" | `producer.py` |
| Function alert threshold | `AvgMetricValue < 0` is a coursework threshold, not an operational policy | `function_app.py` |
| Content Safety threshold | Block at severity ≥ 4 is a coursework threshold, not an operational policy | `content_safety_test.py` |

## Repository structure

| Folder | Scripts (run order) | Purpose |
|---|---|---|
| `phase1_lakehouse/` | `bronze_ingestion.py` → `silver_transformations.py` → `gold_agg.py` → `scd_type2.py` → `rdd_dataframe.py` | Medallion Delta tables, SCD Type 2 MERGE, RDD vs DataFrame plans |
| | `spark_session.py` | Shared Spark + ADLS config |
| | `spark_test.py`, `adls_test_connection.py` | Setup checks used to confirm Spark and ADLS access |
| `phase2_streaming/` | `producer.py`, `asa_query.sql`, `function_app/` | Async Event Hubs producer, Stream Analytics query, blob-triggered Function |
| `phase3_serving/` | `serving_docs.py` → `ingest_data.py` → `ru_benchmark.py`; `silver_export.py` + `adx_queries.kql`; `app.py` | Cosmos DB load and RU benchmark, ADX export and KQL, Streamlit dashboard |
| `phase4_mlops/` | `data_preparation.py`, `llm_inference.py`, `content_safety_test.py` | AutoML train/test files, LLM summary with JSON validation, Content Safety tests |
| `tests/` | `test_folder_structure.py`, `test_llm_inference.py` | Run by CI |
| `.github/workflows/` | `evaluate.yml` | ruff + pytest on every push and pull request |

## Setup

### Prerequisites
- Linux, macOS or WSL2 with Ubuntu 24.04 on windows (only version tested)
- Java 17
- [uv](https://docs.astral.sh/uv/)
- Azure CLI
- Azure Functions Core Tools 4
- An Azure subscription
-  Kaggle API token in `~/.kaggle/access_token`

```bash
git clone https://github.com/DanielAnthonyJones/azure-end-to-end-data-platform.git
cd azure-end-to-end-data-platform
uv sync
uv run pre-commit install
```

`requirements.txt` is exported from `uv.lock` for anyone not using uv: `pip install -r requirements.txt`.

### Environment variables
Create a `.env` in the repo root (it is gitignored, never commit it):

```
AZURE_STORAGE_ACCOUNT=
AZURE_STORAGE_KEY=
EVENTHUB_CONNECTION_STR=      # send-only policy
EVENTHUB_NAME=sales-events
COSMOS_ENDPOINT=
COSMOS_KEY=
AZURE_OPENAI_BASE_URL=        # https://<foundry-resource>.services.ai.azure.com/openai/v1/
AZURE_OPENAI_API_KEY=
AZURE_OPENAI_DEPLOYMENT=      # deployment name, e.g. gpt-4.1-mini-2
CONTENT_SAFETY_ENDPOINT=      # https://<foundry-resource>.cognitiveservices.azure.com/
```

### Azure resources
All in resource group `rg-bda-cw2`, region **Germany West Central**.

| Phase | Resource | Settings |
|---|---|---|
| 1 | Storage `cw2dataw2086277` | ADLS Gen2 (hierarchical namespace), LRS, containers `bronze`, `silver`, `gold`, `streaming-sink` |
| 2 | Event Hubs `ehn-cw2` / hub `sales-events` | Basic, 1 TU, 2 partitions |
| 2 | Stream Analytics `asa-cw2` | Standard V2, 1/3 SU, output `streaming-sink/{date}/{time}`, line-separated JSON |
| 2 | Function App `func-cw2-w2086277` | Linux Consumption, Python 3.12, app setting `STREAMING_SINK_STORAGE` |
| 3 | Cosmos DB `cosmos-cw2` | NoSQL, serverless, database `salesdb`, container `products` (`/product_id`) |
| 3 | ADX free cluster | Database `SalesAnalytics`, table `SilverSales` |
| 4 | Azure ML workspace | AutoML classification on `PurchaseIntent`, 15-minute cap |
| 4 | Foundry `cw-foundry` | `gpt-4.1-mini` Global Standard deployment; Content Safety on the same resource |

### Running each phase (from the repo root)

```bash
# Phase 1: upload the CSV to the root of the bronze container first
uv run python phase1_lakehouse/bronze_ingestion.py
uv run python phase1_lakehouse/silver_transformations.py
uv run python phase1_lakehouse/gold_agg.py
uv run python phase1_lakehouse/scd_type2.py
uv run python phase1_lakehouse/rdd_dataframe.py

# Phase 2: start the Stream Analytics job, then
uv run python phase2_streaming/producer.py --rate 10 --duration 120
cd phase2_streaming/function_app && func azure functionapp publish func-cw2-w2086277 --python

# Phase 3
uv run python phase3_serving/serving_docs.py
uv run python phase3_serving/ingest_data.py
uv run python phase3_serving/ru_benchmark.py
uv run python phase3_serving/silver_export.py      # then ingest data/serving/silver_for_adx.csv into ADX
uv run streamlit run phase3_serving/app.py

# Phase 4
uv run python phase4_mlops/data_preparation.py     # upload data/automl/train.csv and test.csv to AutoML
uv run python phase4_mlops/llm_inference.py
uv run python phase4_mlops/content_safety_test.py
```

### Setup notes
- **Region:** the subscription policy blocks UK South, so everything is in Germany West Central.
- **Versions:** PySpark is pinned to 4.0.x to match delta-spark 4.0 (newer PySpark fails with `NoSuchMethodError`). ADLS access uses `hadoop-azure` 3.4.1, matching Spark 4.0's Hadoop.
- **Function App:** created with the CLI because Linux Consumption is no longer offered in the portal.
- **Cosmos DB:** created with the CLI (`--capabilities EnableServerless`) because the portal only offered test regions.
- **LLM:** GitHub Models was retired on 30 July 2026, so Microsoft Foundry is used.
- **Streamlit fallback:** if Cosmos DB is unavailable, `app.py` reads the exported copy in `data/serving/cosmos_products`.

## Cost and teardown
Event Hubs, Stream Analytics, the Function App and the Azure ML workspace was deleted after evidence was captured. ADLS storage, Cosmos DB (serverless) and the Foundry deployment (pay per token) are kept because they cost nothing or close to nothing while idle.

## Attribution
El Kharoua, R. (2024) *Predict Consumer Electronics Sales Dataset*. Kaggle. Available at: https://doi.org/10.34740/KAGGLE/DSV/8733281 (Accessed: 17 December 2026). Licensed under CC BY 4.0.
