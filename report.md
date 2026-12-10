# food-elt-pipeline: Project Report

DS 4300 final project. ELT pipeline on the medallion architecture (raw → clean → curated)
over the Floci lakehouse stack. Status markers: **done**, **planned** (not built yet).

---

## Step 1: Plan (done)

### Datasets

| # | Dataset | Source | Format | Join key |
|---|---------|--------|--------|----------|
| 1 | USDA FoodData Central: Branded Foods, release 2026-10-29 | fdc.nal.usda.gov (bulk CSV download) | CSV | `gtin_upc` |
| 2 | Open Food Facts product dump, US subset | world.openfoodfacts.org/data (JSONL dump) | JSONL (nested) | `code` |
| 3 | **FDA Food Recall Enforcement Reports** | openFDA, `https://download.open.fda.gov/food/enforcement/food-enforcement-0001-of-0001.json.zip` (export 2026-12-08) | JSON | UPCs extracted from `product_description` / `code_info` |

**How the third dataset joins.** openFDA has no structured barcode field: the `openfda`
object is empty in all 29,673 records. Barcodes appear only as free text, for example
`"... 50 teabag tin. UPC  742676401100"`. We extract them with a regex: digit runs that
follow `UPC`/`GTIN`/`EAN`/`barcode`, plus bare runs of 12–14 digits. We normalize them to
GTIN-14 (keep digits only, then left-pad to 14) and join them to FDC `gtin_upc` and OFF
`code`, which get the same normalization. This was measured on the full files:

| Measure | Count |
|---|---|
| Recall records | 29,673 |
| Records that mention UPC/GTIN/EAN/barcode | 15,422 (52%) |
| Records with ≥1 extracted code | 13,404 |
| Distinct extracted codes / codes with a valid GTIN check digit | 19,081 / 13,465 |
| Distinct codes matching FDC / OFF / either | 2,960 / 4,405 / 4,652 |
| **Recall records matching FDC / OFF / either** | **2,582 / 3,725 / 3,940 (13%)** |
| Fallback: recall rows whose normalized `recalling_firm` equals an FDC `brand_owner` | 11,749 (1,458 distinct firms) |

The dataset meets the requirement: it is public, it comes from a different source, and
it joins to both FDC and OFF on barcode. The low match rate is expected and is
discussed in Step 5: many recalls cover produce, bulk, or foodservice items that have
no retail UPC, and many predate the FDC/OFF catalogs. Firm name (`recalling_firm` ↔
`brand_owner`) is a secondary, coarser key for firm-level analysis.

### Business questions (each needs all three datasets)

1. **Which food categories carry the most recall risk, and is it concentrated in
   ultra-processed foods?** Compute recalls per 1,000 products by FDC
   `branded_food_category`, crossed with OFF `nova_group` / `nutriscore_grade`, and split
   by FDA `classification` (Class I = most serious).
   FDA supplies the recalls; FDC supplies the categories and the product counts used as
   the denominator; OFF supplies the processing and nutrition grades.
2. **For undeclared-allergen recalls, which allergens are missed, and could the label
   data have flagged them?** Parse the allergen from FDA `reason_for_recall`. Check it
   against FDC `ingredients` and OFF `allergens_tags`. Rank brand owners that have
   repeat allergen recalls.

### Initial pipeline plan

`docker compose up` runs four stages. (1) Bootstrap the source systems. (2) Extract
from each source into `s3://…/raw/<dataset>/<date>/` and write a manifest. (3) Spark
cleaning writes Iceberg clean tables. (4) Spark integration writes Iceberg curated
tables, registers them in Glue, creates the Athena views, and runs validation.

---

## Step 2: Source systems (done)

`docker compose up` starts the `ingest` container, which runs `ingest/load_sources.py`. It loads
all three datasets, records the baseline counts, and exits.

| Dataset | Source system | Object | Why |
|---|---|---|---|
| FDC | RDS for PostgreSQL on Floci (`food-sources-db`, database `sources`) | `fdc.food`, `fdc.branded_food` | Relational CSVs sharing the key `fdc_id`. `branded_food.fdc_id` is a primary key with a foreign key to `food`, so the source enforces the relationship. |
| OFF | MongoDB 7 container | `off.products` | Nested documents (`nutriments` object, `*_tags` arrays) whose keys vary per product. A document store keeps them as published. OFF itself runs on MongoDB. |
| FDA recalls | Same RDS instance, schema `fda` | `fda.food_enforcement` | Flat records with a fixed set of 25 string fields. The only nested object (`openfda`) is empty in every record and is stored as JSONB. Two fields are sometimes absent (`termination_date` in 1,439 records, `more_code_info` in 16,537); they become NULL. |

**FDC files used.** Only `branded_food.csv` (barcode, brand owner, category, ingredients)
and `food.csv` (product description). The questions don't need `food_nutrient.csv`
(26.2 M rows) or `nutrient.csv`, because OFF supplies the nutrition data.

**Loaded as published.** Every column is TEXT except the FDC key `fdc_id`, and quoted
empty CSV fields stay `''`. All type casting happens in Step 4. Before building the
loader, every value was checked against a typed schema: `serving_size` has 2 non-numeric
values and `modified_date` has 2,526 empty ones, so typing at load time would fail or
change the data. A read-only `etluser` (SELECT only) is created for the extract step.

**Baseline counts.** For each table, the loader counts the records it read from the
file. It then checks that the count reported by Postgres or MongoDB equals it, and for
OFF also equals `_subset_stats.json`. Finally it writes the counts to
`s3://food-lake/baseline/source_counts.json`, and Step 3 checks its extract against that
file.

| Source system | Object | Rows / docs |
|---|---|---|
| Postgres | `sources.fdc.food` | 2,010,212 |
| Postgres | `sources.fdc.branded_food` | 2,010,212 |
| Postgres | `sources.fda.food_enforcement` | 29,673 (7,994 distinct `event_id`) |
| MongoDB | `off.products` | 1,011,382 (subset of 4,954,984) |

**Reruns.** An audit record (`public.load_audit`, `off._load_audit`) stores each
object's source file size and row count. A rerun skips any object whose audit record
still matches, and reloads anything else from scratch: Postgres in a single transaction,
MongoDB by dropping and refilling the collection. Reruns therefore never duplicate rows.

**Tested 2026-12-09.**
- The first load took about 4.5 minutes: `fdc.branded_food` 135 s, `fdc.food` 15 s,
  FDA 1 s, OFF 101 s. A same-day rerun skipped every object and finished in 4 s.
- A cold start (`docker compose down`, then `up`) reloads Postgres, because Floci removes
  its RDS container on shutdown. MongoDB is skipped, because its data lives in a named
  volume.
- Direct queries match the baseline. `etluser` gets `permission denied` on writes.
- An empty FDC `modified_date` stays `''` (2,526 rows), and an absent FDA
  `termination_date` is NULL (1,439 rows).

**Scoping decisions.** OFF is filtered to `countries_tags ∋ en:united-states` and 18
fields, with values unchanged (`scripts/make_off_subset.py`). The subset is deliberately
*not* filtered to FDC matches. FDA is a one-time bulk snapshot (one request, no API
polling), stored at `data/source/fda_recalls/` with the openFDA `download.json` index
that was used. SHA-256 of the zip:
`0a127ac62a3dae4a27f346991e4449515ac85551590ba443c7b40a0bb1212239`.

**Duplicates found while loading (for Step 4).** 3 OFF barcodes appear twice, so the
`code` index is not unique. `fdc_id` is unique in both FDC files, and both files hold
the same set of IDs.

---

## Step 3: Extract → raw/bronze (done)

`ingest/extract_raw.py` (about 120 lines of Python) runs in the same `ingest` container
right after `load_sources.py`, and only if loading succeeded. It reads each source as the read-only
`etluser` and writes one gzipped file per source object:

| Dataset | Source system → object | Raw file | Rows |
|---|---|---|---|
| fdc | Postgres `sources.fdc.food` | `raw/fdc/<date>/food.csv.gz` | 2,010,212 |
| fdc | Postgres `sources.fdc.branded_food` | `raw/fdc/<date>/branded_food.csv.gz` | 2,010,212 |
| fda | Postgres `sources.fda.food_enforcement` | `raw/fda/<date>/food_enforcement.csv.gz` | 29,673 |
| off | MongoDB `off.products` | `raw/off/<date>/products.jsonl.gz` | 1,011,382 |

All files are in bucket `s3://food-lake/`; the total is 443 MB compressed.

**No transformation.**
- **Postgres tables** are written by Postgres itself (`COPY (SELECT * FROM t) TO STDOUT
  WITH (FORMAT csv, HEADER)`). A NULL is an unquoted empty field and `''` is a quoted
  `""`.
- **MongoDB documents** are written one per line, without the `_id` that MongoDB adds
  on insert.
- **Verified against the source files:**
  - Both FDC tables parse to exactly the same rows, in the same order, as `food.csv`
    and `branded_food.csv`.
  - The OFF lines are byte-identical to the subset.
  - The FDA rows match all 29,673 JSON records field for field (0 mismatches), and
    absent keys are written as NULL.

**Manifest** (`_manifest.json`, one per dataset): dataset, `date_loaded`, source system,
extract time, and each file with its source object and row count.

**Counts match Step 2.** Each object's extracted row count is checked against
`s3://food-lake/baseline/source_counts.json`. A mismatch fails the run before the
manifest is written.

**Same-day reruns.** Before writing, the job deletes that dataset's `raw/<dataset>/<date>/`
folder. Tested: a rerun replaced the 7 files and left 7. `date_loaded` is the UTC date.

Run time: about 2.5 minutes.

---

## Step 4: Cleaning → Iceberg (planned)

- **Types:** explicit schema for every attribute. Examples: `fdc_id` INT; `serving_size`
  DOUBLE (2 non-numeric values flagged); `modified_date` DATE; FDA `*_date` `yyyyMMdd` → DATE; OFF `created_t` / `last_modified_t`
  Unix seconds → TIMESTAMP.
- **Flatten / explode:** OFF `nutriments` → selected columns only (`energy-kcal_100g`,
  `sugars_100g`, `sodium_100g`, …). OFF `*_tags` → child tables via `explode_outer`
  (some arrays are null). FDA extracted UPC list → child table
  `recall_product_code(recall_number, gtin14)`.
- **Key normalization:** barcodes become digits-only, left-padded to GTIN-14. Codes
  that fail the GTIN check digit are flagged, which drops lot numbers that happen to look
  like UPCs. Firm and brand names are trimmed, lowercased, stripped of diacritics and
  punctuation, and stripped of suffixes like `inc` / `llc` / `co`.
- **Duplicates found so far:**
  - FDC has 2,010,212 rows but only 443,254 distinct GTINs, because each product appears
    in several releases. Keep the latest `modified_date` per GTIN and flag the rest.
  - FDA has 1 record with an empty `recall_number`; flag it.
  - OFF has 3 `code` values that appear twice.
  - Exact counts of removed and flagged rows will be documented once the jobs run.

---

## Step 5: Integration → curated (planned)

- **Join:** `recall_product_code` → `fdc_branded` on `gtin14` (left join), then → `off_products` on `gtin14`.
- **Unmatched rows (measured so far):**
  - 16,269 recalls have no extractable barcode: produce, bulk, and foodservice items.
  - Of the 13,404 recalls that do have codes, 9,464 match neither catalog. Likely causes:
    the products were discontinued before the catalogs existed; private-label or
    regional products; regex false positives.
  - Short (8-digit) codes give false matches. Recall F-0336-2013 (Sunland nut butters)
    "matches" OFF `20003395`, which is German ground hazelnuts. Treat 8-digit matches as
    low-confidence unless the brand owner or description agrees.
  - FDC↔OFF overlap is 368,352 of 443,254 FDC GTINs (83%), consistent with OFF having
    imported USDA branded data.
- **Planned curated tables:** one row per meaning, as listed.
  - `recall_product`: one recalled product barcode in one recall event, with category,
    NOVA group, Nutri-Score, and classification.
  - `category_recall_rate`: one FDC category × NOVA group × classification, with recall
    count, product count, and rate per 1,000.
  - `allergen_recall`: one undeclared allergen in one recall, with flags for "in FDC
    ingredients" and "in OFF allergens_tags".

---

## Step 6: Validation (planned)

- Row counts raw → clean → curated per table.
- Join keys: not null, and unique where expected (`gtin14` in clean FDC and OFF;
  `recall_number` in clean FDA).
- Trace 3 records by hand from source to curated. Candidates that join to both FDC and
  OFF:
  - **F-1519-2016**: Harris Teeter white chocolate macadamia cookies, undeclared peanut,
    Class II. FDC stores the GTIN as 11 digits (`07203695132`) and OFF as 13
    (`0007203695132`); they meet only after padding to 14.
  - **F-0651-2022**: Dole baby spinach, Listeria, Class I, 8-digit code `20737696`.
  - A third candidate is still to be picked.
  - The Republic of Tea recall (event 100384) matches neither catalog, so it is an
    unmatched-row example rather than a trace.
- Everything runs on `docker compose up`, using `depends_on:
  service_completed_successfully`.

## Step 7: Athena (planned)

- Register the curated tables in Glue.
- Create ≥3 views: recall rate by category × NOVA; top missed allergens; brand owners
  with repeat allergen recalls.
- Results and screenshots go in the slide deck.
