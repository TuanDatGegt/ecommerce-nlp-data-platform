# E-COMMERCE AMAZONE REVIEW CHATBOX

This project analyzes then sentiments for customer and use the Amazon review dataset on Kaggle for analyst and I using the review customer for Natural Language Processing (NLP) for training the chatbox using RAG module to import with the this Repository. The second Repository I will using for training that NLP and connection the dataset in this pipeline. 

## Dataset and Architecture
- Kaggle Dataset
- MinIO
- PosgreSQL
- RAG
- Airflow
- Streamlit
- ChromeDB
- Fast API

## Key Objectives
- Analyze rating vs popularity for any product
- Explore product in best choice
- Support customer to choose a product at good
- Suggestion product for customer

## Data storage configuration

Set `DATA_LAKE_PATH`, `RAW_DATA_PATH`, `SAMPLE_DATA_PATH`, and `MANIFEST_PATH`
in `.env` to the mounted dataset drive. Bronze, Silver, Gold, DLQ, and metadata
use `DATA_LAKE_PATH` as their storage root.

The Bronze downloader uses TSV files already present in `RAW_DATA_PATH`.
Otherwise, KaggleHub downloads and extracts the dataset directly into
`RAW_DATA_PATH`, bypassing its default OS cache. When running with Docker
Compose, the configured data lake is mounted into Airflow at `/opt/airflow/data`.

## Read-only Gold dashboard

The local dashboard reads the existing `gold/dashboard/parts/`,
`gold/nlp_features/`, and `gold/dim_product/` Parquet files. It does not run or
write pipelines while serving requests. The Gold data lake must already exist
at `DATA_LAKE_PATH`.

Run the API and static page locally:

```bash
PYTHONPATH="$PWD" WEB_DUCKDB_MEMORY_LIMIT=512MiB WEB_DUCKDB_THREADS=1 uvicorn web.backend.main:app --host 127.0.0.1 --port 8000
```

Open <http://127.0.0.1:8000/>. The API provides `/health`, `/categories`,
`/categories/{category}/summary`, `/rating-distribution`, `/trend`,
`/top-products`, `/word-cloud`, and paginated `/reviews`.

Gold product names are normalized once per distinct `(category, product_id)`.
The dimension keeps the original title and records `short_name`, `name_rule`,
and `review_count`. Silver has no `ingest_time`, so title selection uses the
latest `review_date`; ties are resolved by descending title and then
`review_id`. Top products retain the original title for details/tooltips, while
the word cloud groups matching short names and sums `review_count`.

To generate only the Gold product dimension for all Silver categories, after
reviewing the scratch sample, run:

```bash
PYTHONPATH="$PWD" python -m pipeline.gold.product_dimension
```

The command writes under `GOLD_DATA_PATH`; use `--category Wireless` for one
category.

The regular Gold pipeline also creates `dim_product` before dashboard
aggregations. To regenerate all Gold categories from existing Silver (this
overwrites the Gold category outputs), run:

```bash
PYTHONPATH="$PWD" DUCKDB_MEMORY_LIMIT=4.5GB DUCKDB_THREADS=1 DUCKDB_MAX_TEMP_SIZE=50GB \
GOLD_DIM_DUCKDB_MEMORY_LIMIT=1GiB GOLD_DIM_DUCKDB_THREADS=1 \
python -m pipeline.gold.pipeline --force
```

To run the single-service container with the data lake mounted read-only:

```bash
docker compose --project-directory . -f docker/docker-compose.web.yml up --build
```

`DATA_LAKE_PATH` selects the host data directory for Compose; the container
exposes the mounted files internally at `/data`.
