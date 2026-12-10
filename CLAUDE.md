 # food-elt-pipeline: project context

DS 4300 final project: a custom ELT pipeline on the medallion architecture,
built on the course's Floci (emulated AWS) lakehouse stack. Deliverables: a zip
of this repo (Gradescope) and a PDF slide-deck report.

## Assignment checklist (condensed)

1. **Plan**: dataset pair + a third public dataset that joins to one of them
   (record its source, name, join key); 2 business questions needing all three;
   initial pipeline plan.
2. **Source systems**: load each dataset into a source system suited to its
   format; justify each choice; record row/document counts as a baseline.
3. **Extract → bronze**: repeatable Python/shell extract with **no
   transformation** into `s3://.../raw/<dataset>/<date_loaded>/`; a manifest per
   dataset (source system, extract time, file names, row counts); counts must
   match Step 2; rerunning on the same day must not duplicate data.
4. **Cleaning**: Spark reads raw; explicit types for every attribute; flatten
   nested JSON, explode arrays into child tables; normalize join keys (trim,
   case, diacritics, leading zeros); find duplicates, remove or flag, document
   counts; write each cleaned dataset as an Iceberg table.
5. **Integration**: join all three on normalized keys; document rows on each
   side that fail to join and why; curated Iceberg tables answering the
   questions; document what one row of each table means.
6. **Validation**: row counts raw → clean → curated; join keys not null and
   unique where expected; by-hand trace of 3 records source → curated; **the
   whole pipeline, including source-system bootstrap, runs on
   `docker compose up`**.
7. **Athena**: curated tables in the Glue Data Catalog; 3+ Athena views or saved
   queries answering the questions; results in the report.

Rules: don't hammer data sources with repeated requests; large datasets stay out
of git but must be available to graders (instructor mentioned a shared data
folder; details pending).

## Where this repo came from

Copied (no history) from the course repo `intro-DE-floci` (OneShop lakehouse).
Kept as-is and working: `docker-compose.yaml`, `spark/`, `init/01-bootstrap-lake.sh`.
**Templates still to replace**: `jobs/*.py` (OneShop bronze/silver jobs),
`init/01-bootstrap-lake.sh` (still creates the OneShop Glue db `accounts`), and
`README.md` (still the course README). Done: `loadgen/` → `ingest/`
(Step 2), `compose-spark-intro.yaml` merged into `docker-compose.yaml`.

Key differences from the course repo's pattern:
- Course "bronze" = Iceberg tables with types cast. **This project's bronze =
  untransformed raw files** under `raw/<dataset>/<date_loaded>/` + manifest.
  Same-day idempotency: overwrite that date's prefix.
- The course runs jobs by hand with `spark-submit`; here a pipeline service must
  run everything from `docker compose up` (`depends_on` with
  `service_completed_successfully`).

Floci gotchas (from the course README): the access key must be 12 digits
(`000000000000`) and equal to `spark.sql.catalog.glue.warehouse`; Glue databases
need a `LOCATION` or `CREATE TABLE` fails; Athena runs on DuckDB (not Trino),
and Athena CTAS with `table_type='ICEBERG'` is unsupported; Spark's
`table.snapshots` metadata syntax fails, use PyIceberg.

## Datasets

All data lives under `data/` (gitignored). Never commit it.

### 1. USDA FoodData Central: Branded Foods (CSV, release 2026-10-29)
- `data/source/fdc/FoodData_Central_branded_food_csv_2026-10-29/` (3.4 GB with zip)
- Main files: `branded_food.csv` (fdc_id, brand_owner, brand_name, **gtin_upc**,
  ingredients, serving_size, branded_food_category, market_country, ...),
  `food.csv` (fdc_id, description, ...; `microbe_data` holds a JSON string),
  `food_nutrient.csv` (1.5 GB: fdc_id, nutrient_id, amount), `nutrient.csv`
  (id, name, unit_name).
- `gtin_upc` is a quoted string, typically 14 digits (`00027000612323`).
- Pipeline uses only `branded_food.csv` + `food.csv` (decided 2026-12-09: the
  questions don't need nutrients; OFF covers nutrition). `fdc_id` unique in
  both, same ID set; 2,010,212 rows each but only 443,254 distinct GTINs.

### 2. Open Food Facts: product dump (JSONL)
- Full dump `data/source/off/openfoodfacts-products.jsonl.gz`: 14 GB gzip,
  4,954,984 products, ~26 KB / ~190 keys each. Too big to use directly.
- **Subset** built by `scripts/make_off_subset.py` →
  `data/subset/off_us/part-0000{0..4}.jsonl.gz` + `_subset_stats.json`:
  products with `countries_tags` containing `en:united-states`, 18 fields kept,
  **1,011,382 records**, 235 MB gzipped (~1.7 GB uncompressed), 0 unparseable.
  Values unchanged; nested `nutriments` and the `*_tags` arrays kept on purpose
  for Step 4. Deliberately NOT filtered to FDC matches (Step 5 needs unmatched
  counts). Document the subsetting as a Step 1/2 scoping decision.
- `code` is a string barcode, mostly 13-digit EAN (some 8-digit). Keep it a
  string. Join to FDC: digits only, left-pad both sides to 14 (GTIN-14).
- `nutriments` keys vary per product (`sugars_100g`, `sodium_100g`, ...): pick
  the keys needed, don't flatten everything. Some tag arrays are `null`
  (use `explode_outer`). `created_t`/`last_modified_t` are Unix seconds.
- Many US records carry `brand_owner`, suggesting OFF imported USDA branded
  data: expect high barcode overlap with FDC; worth noting in the report.
- 3 raw `code` values appear twice (non-unique index).

### 3. FDA Food Recall Enforcement Reports (openFDA, JSON, export 2026-12-08)
- `data/source/fda_recalls/food-enforcement-0001-of-0001.json` (40 MB; zip +
  `download_index_2026-12-08.json` kept). One bulk download, no API polling.
- 29,673 records, 25 flat string fields; `openfda` is empty in every record;
  dates are `yyyyMMdd` strings; `recall_number` unique (1 empty).
- No barcode field: UPCs are regex-extracted from `product_description` /
  `code_info` / `more_code_info` → GTIN-14. 3,940 recalls match FDC or OFF
  (2,582 FDC, 3,725 OFF). Fallback key: normalized `recalling_firm` ↔
  `brand_owner` (11,749 rows). Details and business questions in `report.md`.
- Some keys absent: `termination_date` (1,439), `more_code_info` (16,537).

## Containers (decided 2026-12-10: keep the count small)
- Ours: `floci`, `mongo`, `ingest` (Steps 2+3: `load_sources.py && extract_raw.py`,
  then exits), `spark-iceberg`. Plan: Steps 4-7 run as `spark-submit` jobs inside
  `spark-iceberg` (depends_on `ingest` completed successfully), then Jupyter starts.
- Rerun Step 3 alone: `docker compose run --rm ingest python -u extract_raw.py`.

## Step 2 source systems (`ingest/load_sources.py`, service `ingest`)
- RDS Postgres on Floci `food-sources-db`, db `sources`: `fdc.food`,
  `fdc.branded_food`, `fda.food_enforcement`; all TEXT except `fdc_id`
  (values as published; Step 4 types them). Read-only `etluser`/`etlpassword`.
- MongoDB 7 container `mongo` (volume `mongo_data`): `off.products`.
- Baseline counts → `s3://food-lake/baseline/source_counts.json`; Step 3's
  extract must match it. Reruns skip objects whose audit record
  (`public.load_audit`, `off._load_audit`: file bytes + row count) matches.
- Tested 2026-12-09: first load ~4.5 min, rerun skips all (4 s). Floci deletes
  the RDS container on `down`, so a cold `up` reloads Postgres (~2.5 min); Mongo
  persists via volume. Container names are prefixed `food-` (the course repo's
  stopped `floci`/`spark-iceberg` containers hold the unprefixed names). RDS
  shell: `docker exec <floci-aws-rds-db-...> psql -U etluser -d sources`.
- System Python has no pip/venv; test Python against stubs or inside Docker.

## Step 3 extract (`ingest/extract_raw.py`, service `ingest`)
- ~120-line Python script (psycopg COPY CSV HEADER, pymongo, boto3); waits on
  runs right after `load_sources.py` in the same container. One file per object:
  `s3://food-lake/raw/<dataset>/<YYYY-MM-DD UTC>/<object>.{csv,jsonl}.gz` +
  `_manifest.json`. Same-day rerun deletes the date folder first.
- Postgres CSV: NULL = unquoted empty, '' = `""` (Step 4 Spark reads must keep
  that distinction). OFF JSONL drops Mongo `_id`.
- Verified 2026-12-10: values identical to the source files; rerun leaves 7 files.

## Open questions for the instructor
- Shared data folder: location, size limit, layout; do graders place files in
  `data/` by hand or should the pipeline download from a link?
- Is a documented subset (with the script) acceptable in place of the full dump?

## Plan for grader data access
Pipeline reads from `data/` (mounted). A fetch/check step at the start of
`docker compose up` verifies expected files + SHA-256; downloads once if a
direct URL is set in `.env`, otherwise fails with a clear message saying which
files to get and where.

## Next steps
1. Step 1 done (see `report.md`).
2. Step 2 done and tested.
3. Step 3 done. Next: Step 4 Spark cleaning jobs reading `raw/` (keep Jupyter in
   `spark-iceberg`: user wants it for Step 7 query screenshots).
