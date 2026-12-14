# Food recalls ELT pipeline (DS 4300 Project 2)

An ELT pipeline on the medallion architecture that joins packaged-food catalogs to FDA
food recalls by barcode.

**Business questions** (each needs all three datasets):

1. Which food categories carry the most recall risk, and is it concentrated in
   ultra-processed foods?
2. For undeclared-allergen recalls, which allergens are missed, and could the label data
   have flagged them?

## Datasets

| Dataset | Source | Version | Used by the pipeline | Source system |
|---|---|---|---|---|
| USDA FoodData Central, Branded Foods (pair #4) | [fdc.nal.usda.gov](https://fdc.nal.usda.gov/download-datasets) | release 2026-10-29 | `branded_food.csv`, `food.csv` (2,010,212 rows each) | RDS PostgreSQL, schema `fdc` |
| Open Food Facts product export (pair #4) | [world.openfoodfacts.org/data](https://world.openfoodfacts.org/data) | JSONL dump | US subset: 1,011,382 products, 18 fields | MongoDB, `off.products` |
| FDA Food Recall Enforcement Reports (third dataset) | [openFDA](https://open.fda.gov/apis/food/enforcement/), bulk file `food-enforcement-0001-of-0001.json.zip` | export 2026-12-08 | 29,673 recalls | RDS PostgreSQL, schema `fda` |

**Join key:** the barcode. FDC `gtin_upc` and OFF `code` are barcode fields; FDA recalls
have none, so the pipeline extracts UPCs from the recall text. All three are normalized to
GTIN-14 (digits only, left-padded with zeros to 14).

**Open Food Facts subset.** The full dump is 14 GB compressed (about 5 million products).
[`scripts/make_off_subset.py`](scripts/make_off_subset.py) keeps the products sold in the
United States and the 18 fields the project uses, with values unchanged. The subset is
what the pipeline loads; the script is included to show how it was made and is not part
of the pipeline run.

## Getting the data
1. Download **`food-elt-data.zip`** (about 550 MB) from the
   [shared folder](https://northeastern-my.sharepoint.com/:f:/g/personal/jiang_mar_northeastern_edu/IgDMgwR6B7jVQISbw1P45rmNAXENaIfiH1LCSBIe1jM7VGk?e=pYigG4).
2. Unzip it in the repository folder, so that `data/` sits next to `docker-compose.yaml`:

```
data/
├── source/
│   ├── fdc/FoodData_Central_branded_food_csv_2026-10-29/
│   │   ├── branded_food.csv
│   │   └── food.csv
│   └── fda_recalls/
│       └── food-enforcement-0001-of-0001.json
└── subset/off_us/
    ├── part-00000.jsonl.gz … part-00004.jsonl.gz
    └── _subset_stats.json
```

## Running the pipeline

**Requirements:** Docker with Docker Compose, and at least 8 GB of memory available to
Docker (Spark runs with 4 GB). On Windows, keep the repository inside the WSL file system
rather than under `/mnt/c`, which is much slower.

```bash
docker compose up -d --build
```

This one command runs every step, in order:

| Order | Container | What it does | Time |
|---|---|---|---|
| 1 | `food-floci`, `food-mongo` | start the emulated AWS services and MongoDB | < 1 min |
| 2 | `food-ingest` | **Step 2**: creates the RDS Postgres instance, loads FDC + FDA into it and OFF into MongoDB, writes baseline counts. **Step 3**: extracts every source object, untransformed, to `s3://food-lake/raw/<dataset>/<date>/` with a manifest. Then exits. | ~9 min |
| 3 | `food-spark-iceberg` | **Steps 4–7** (`jobs/run_pipeline.sh`): clean → curate → validate → Athena saved queries. Then starts Jupyter. | ~4 min |

The first run also builds the images (several more minutes). `spark-iceberg` waits for
`ingest` to finish successfully (`depends_on: service_completed_successfully`), and
`run_pipeline.sh` stops at the first failing step.

## Results

| What | Where |
|---|---|
| Athena query results (Step 7) | Jupyter at http://localhost:8888 → `notebooks/athena_results.ipynb` → Run All |
| Validation checks (Step 6) | `docker logs food-spark-iceberg 2>&1 \| sed -n '/Step 6: validate/,/Step 7/p'` |
| Buckets, Glue tables, RDS instance | Floci console: http://localhost:4566/_floci/ui |

**Lake layout** (one bucket, `s3://food-lake/`):

| Prefix | Layer | Contents |
|---|---|---|
| `baseline/` | — | `source_counts.json`: row counts of each source object (Step 2) |
| `raw/<dataset>/<date>/` | bronze | untransformed extract files + `_manifest.json` (Step 3) |
| `clean/` | silver | Iceberg tables: `fdc_product`, `fda_recall`, `fda_recall_upc`, `off_product`, `off_product_tag` (Step 4) |
| `curated/` | gold | Iceberg tables: `recall_product`, `category_recall_rate`, `allergen_recall` (Step 5) |
| `athena-results/` | — | Athena query output (Step 7) |

The clean and curated tables are registered in the Glue Data Catalog (databases `clean`
and `curated`). Step 7 creates four Athena saved queries: `q1_recall_rate_by_nova`,
`q1_top_categories`, `q2_allergen_label_check`, `q2_repeat_allergen_brand_owners`.

**Inspecting the stack by hand:**

```bash
# Source systems
docker exec -it -e PGPASSWORD=etlpassword $(docker ps -qf name=floci-aws-rds-db) psql -h localhost -U etluser -d sources
docker exec -it food-mongo mongosh off

# Lake
docker exec food-spark-iceberg aws s3 ls --recursive s3://food-lake/raw/
docker exec -it food-spark-iceberg spark-sql      # e.g. SELECT * FROM curated.recall_product LIMIT 5;
```

**Rerunning one step** (the stack must be up):

```bash
docker compose run --rm ingest                                      # Steps 2-3
docker compose run --rm ingest python -u extract_raw.py             # Step 3 only
docker exec food-spark-iceberg sh /home/iceberg/jobs/run_pipeline.sh                                   # Steps 4-7
docker exec food-spark-iceberg spark-submit --driver-memory 4g /home/iceberg/jobs/validate.py 2>/dev/null  # Step 6 only
docker exec food-spark-iceberg python3 /home/iceberg/jobs/athena_queries.py                            # Step 7 only
```

## Repository layout

| Path | Purpose |
|---|---|
| `docker-compose.yaml` | the four containers and their start order |
| `ingest/` | Steps 2–3 container: `load_sources.py` (source systems + baseline counts), `extract_raw.py` (raw extract + manifests), `schema.sql` (Postgres tables, read-only `etluser`) |
| `init/01-bootstrap-lake.sh` | creates the `food-lake` bucket |
| `jobs/` | Steps 4–7, run inside `spark-iceberg`: `clean.py`, `curate.py`, `validate.py`, `athena_queries.py`, and `run_pipeline.sh`, which runs them in order |
| `spark/` | Spark + Iceberg image and its configuration (Glue Iceberg REST catalog, S3) |
| `notebooks/athena_results.ipynb` | runs the Athena saved queries and shows the results |
| `scripts/make_off_subset.py` | one-time script that built the Open Food Facts subset |
