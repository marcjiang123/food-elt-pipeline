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
empty CSV fields stay `''`. All type casting happens in Step 4: for example,
`modified_date` has 2,526 empty values, so typing it at load time would change the data.
The FDC CSVs are loaded with Postgres `COPY ... (FORMAT csv, HEADER)`; FDA records are
written one row per element of `results`. A read-only `etluser` (SELECT only) is created
for the extract step.

**Baseline counts.** After loading, the loader counts each object in its source system
(`count(*)` in Postgres, `count_documents` in MongoDB) and writes the counts to
`s3://food-lake/baseline/source_counts.json`. Step 3 checks its extract against that
file.

| Source system | Object | Rows / docs |
|---|---|---|
| Postgres | `sources.fdc.food` | 2,010,212 |
| Postgres | `sources.fdc.branded_food` | 2,010,212 |
| Postgres | `sources.fda.food_enforcement` | 29,673 (7,994 distinct `event_id`) |
| MongoDB | `off.products` | 1,011,382 (subset of 4,954,984) |

**Reruns.** Every run reloads everything from scratch: the Postgres tables are emptied
(`TRUNCATE`) and refilled in a single transaction, and the MongoDB collection is dropped
and refilled. Reruns therefore never duplicate rows.

**Tested 2026-12-10.**
- A full load took about 2 minutes: Postgres 71 s, MongoDB 53 s. A rerun takes the same
  time and gives the same counts.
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

## Step 4: Cleaning → Iceberg (done)

`jobs/clean.py` (one Spark job) reads the newest raw extract of each dataset, which is
the date folder that has a `_manifest.json`. It checks each file's row count against the
manifest and writes five Iceberg tables to the Glue database `clean`
(`s3://food-lake/clean/`). It runs on `docker compose up` inside `spark-iceberg`, through
`jobs/run_pipeline.sh`, once `ingest` has finished, and takes about 3 minutes.

| Table | One row = | Rows |
|---|---|---|
| `clean.fdc_product` | one FDC product record (`branded_food` joined 1:1 with `food` on `fdc_id`) | 2,010,212 |
| `clean.fda_recall` | one FDA recall record | 29,673 |
| `clean.fda_recall_upc` | one barcode found in one recall's text (child of `fda_recall`) | 20,053 |
| `clean.off_product` | one OFF product, with `nutriments` flattened into columns | 1,011,382 |
| `clean.off_product_tag` | one tag on one OFF product (child of `off_product`) | 5,228,517 |

**Types.** Every column is cast explicitly. The raw CSVs are read as strings and cast;
OFF is read with a typed JSON schema. Examples:
- `fdc_id` and `event_id` → INT;
- `serving_size`, `nova_group` and the nutrient columns → DOUBLE or INT;
- FDC dates (`yyyy-MM-dd`) and FDA dates (`yyyyMMdd`) → DATE;
- OFF `created_t` and `last_modified_t` (Unix seconds) → TIMESTAMP.

All text is trimmed, and `''` becomes NULL. `nutriscore_grade` keeps only `a`–`e`; OFF's
`unknown` and `not-applicable` become NULL.

**Flatten and explode.**
- OFF `nutriments` (a nested object whose keys vary per product): the 9 keys the
  questions need become columns, e.g. `energy-kcal_100g` → `energy_kcal_100g`,
  `sugars_100g`, `sodium_100g`.
- OFF tag arrays: the 5 `*_tags` arrays (allergens, categories, labels, additives,
  ingredients_analysis) are exploded into `clean.off_product_tag(code, gtin14, tag_type,
  tag)`. A NULL or empty array produces no child rows. `countries_tags` is left out,
  because every product has `en:united-states`.
- FDA barcodes: they are extracted from `product_description`, `code_info` and
  `more_code_info` with two regexes (digits after UPC/GTIN/EAN/barcode, and any bare run
  of 12–14 digits), then exploded into `clean.fda_recall_upc`. That covers 13,174 recalls
  and 18,643 distinct GTINs.
  - **Store codes dropped.** 359 extracted codes are GS1 restricted-circulation numbers
    (EAN-13 `20`–`29`, UPC-A number system 2, EAN-8 `2xxxxxxx`), so they are not
    written. Retailers assign these numbers internally, so the same code is a different
    product at a different store. For example, recall F-0336-2013's `UPC 20003395` is
    Fresh & Easy almond butter in FDC but Lidl ground hazelnuts in OFF.
  - Only 9 of the 359 matched either catalog. Dropping them costs 6 of 3,938 matched
    recalls (0.15%).
  - Codes starting `04` (EAN-13 starting with `4`, Germany's GS1 range, e.g. Aldi) are
    real barcodes and are kept; Step 5 spot-checked them.

**Join-key normalization.**
- **Barcodes → `gtin14`:** keep digits only, then left-pad with zeros to 14. Values
  without 8–14 digits become NULL.
  - Example: FDC `01110270160` (11 digits) → `00001110270160`.
  - Example: `0-41415-44563-5` → `00041415445635`.
  - `fda_recall_upc.valid_check_digit` flags codes that pass the GTIN check digit
    (14,436 of 20,053). Codes that fail it are likely lot numbers.
- **Company names → `brand_owner_norm` / `recalling_firm_norm`:** lowercase, strip
  accents, replace punctuation with spaces, remove legal suffixes (`inc`, `llc`, `co`,
  `corp`, `company`, `ltd`, `the`), and collapse spaces.
  - Example: `Société des Produits Nestlé S.A.` → `societe des produits nestle s a`.
  - Five spellings of Coca-Cola (`The Coca-Cola Company`, `Coca-Cola Company  (The)`,
    `Coca Cola`, …) all become `coca cola`.
  - Overall, FDA's 5,589 distinct firm spellings collapse to 5,182.

**Duplicates and bad keys** are flagged, not removed:

| Table | Finding | Count | Handling |
|---|---|---|---|
| `fdc_product` | Rows sharing a GTIN with a newer record of the same product | 1,566,898 (443,254 distinct GTINs) | `is_dup_gtin = true`. The newest `modified_date` (then `available_date`, then `fdc_id`) is kept as the current record. |
| `fdc_product` | `gtin_upc` without 8–14 digits (e.g. `2098661`) | 60 | `gtin14` NULL; can't join on barcode |
| `fda_recall` | Missing `recall_number` | 1 | `is_missing_recall_number = true` |
| `fda_recall` | Duplicate `recall_number` | 0 | `is_dup_recall_number` (all false) |
| `off_product` | Codes sharing a GTIN (3 repeated raw codes + 2 that collide after zero-padding) | 5 | `is_dup_gtin = true`; most recently modified kept |
| `off_product` | Codes with 18–23 digits: OFF's internal IDs for products without a barcode | 37,842 | `gtin14` NULL; can't join |

**Columns dropped**, with reasons:
- `food.food_category_id`: empty in every row.
- `food.microbe_data`: a JSON placeholder with all-null fields in all but 17 of
  2,010,212 rows; the 17 real values are probiotic counts, which no question uses.
- FDA `openfda`: an empty object in every record.

---

## Step 5: Integration → curated (done)

`jobs/curate.py` runs right after `clean.py` in `jobs/run_pipeline.sh` and takes about
30 s. It writes three Iceberg tables to the Glue database `curated`
(`s3://food-lake/curated/`).

**Join (on the normalized barcode `gtin14`):**

```
clean.fda_recall_upc ──gtin14──► clean.fdc_product  (current record: NOT is_dup_gtin)
        │                                 │
 recall_number + event_id              gtin14 (left join)
        ▼                                 ▼
clean.fda_recall                   clean.off_product  (NOT is_dup_gtin) + its allergen tags
```

A recalled barcode is kept if it matches FDC, OFF, or both. The recall join uses a
NULL-safe comparison, because one recall has no `recall_number`.

| Table | One row = | Rows | Answers |
|---|---|---|---|
| `curated.recall_product` | one recalled barcode (one barcode in one recall) that matched an FDC and/or OFF product. Columns: recall fields, `reason_category`, FDC description, brand and category, OFF name, NOVA group, Nutri-Score, and `in_fdc` / `in_off` flags | 5,103 | the base for Q1 and Q2 and for the Step 6 traces |
| `curated.category_recall_rate` | one FDC `branded_food_category` × OFF `nova_group` (NULL = product not in OFF or not graded). Columns: `products` (current FDC products), `recalled_products`, `class_i_recalled_products`, `product_recalls`, `recalled_per_1000_products` | 933 | Q1 |
| `curated.allergen_recall` | one undeclared allergen in one recalled product. Columns: `allergen`, plus `in_fdc_ingredients` (does the FDC ingredient list mention it?) and `in_off_allergen_tags` (does OFF tag it?); each is NULL when that catalog has no data for the product | 921 | Q2 |

**Derived columns:**
- `reason_category` is set by keyword on `reason_for_recall`, first match wins:
  listeria, salmonella, e_coli, botulism, allergen (`undeclared|allergen`),
  foreign_material, other.
- Allergens are 9 keyword groups (milk, egg, peanut, tree_nuts, soy, wheat, fish,
  shellfish, sesame). Each group is matched against both the recall reason and the FDC
  ingredients, and mapped to OFF tags (e.g. `en:milk`, `en:peanuts`, `en:nuts`).

**Rows that fail to join, and why:**

| Side | Rows | Reason |
|---|---|---|
| Recalls with no barcode in their text | 16,498 of 29,673 | produce, bulk and foodservice items have no retail UPC; many records list lot codes only |
| Recalls with barcode(s) but no catalog match | 9,243 | 14,950 unmatched codes: 5,568 fail the GTIN check digit (lot numbers that look like barcodes); the rest are products not in FDC's or OFF's current catalogs (discontinued before they were compiled, or regional/private label) |
| **Recalls matched** | **3,932** (FDC 2,578; OFF 3,717) | |
| FDC current GTINs not in OFF | 74,902 of 443,254 | they join to recalls, but have no NOVA or Nutri-Score: the `nova_group IS NULL` rows of `category_recall_rate` |
| OFF GTINs not in FDC | 605,183 of 973,535 | OFF covers far more products (community-added, imports, store brands); these can match recalls but have no FDC category |
| OFF products with no usable barcode | 37,842 | internal 18–23-digit OFF codes (Step 4); they can never join |
| Recall store codes (GS1 restricted circulation, `2…`) | 359 codes, dropped in Step 4 | retailers reuse them, so they would create false matches; costs 6 matched recalls |

**`04…` codes checked and kept.** These are 14-digit codes starting `04`, i.e. EAN-13
codes starting with `4`, GS1's range for Germany. `4099100…` is Aldi's company prefix.
All 15 sampled matches were the same product (e.g. Aldi brie → OFF "Brie"). They match
OFF far more often than FDC (100 vs 14) because Aldi store brands are poorly covered in
FDC.

**First results:**
- **Q1, by NOVA group:**
  - NOVA 1 (unprocessed): 11.6 recalled products per 1,000.
  - NOVA 2: 6.7.
  - NOVA 3: 7.2.
  - NOVA 4 (ultra-processed): 7.0.

  The highest category is Pre-Packaged Fruit & Vegetables, at 51.6 per 1,000. Recall
  risk is driven by fresh produce and pathogens, not by ultra-processing.
- **Q2:** milk is the most common undeclared allergen (258 recalls), then tree nuts
  (132), soy (127) and peanut (113). For most of these products the FDC ingredient
  list does not mention the allergen either (milk: 145 not listed vs 40 listed).
  Caveat: the FDC record is the product's *current* label, which may have been
  corrected after the recall.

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
  - Two more candidates are still to be picked. F-0651-2022 (Dole baby spinach) no
    longer qualifies: it matched only through the store code `20737696`.
  - The Republic of Tea recall (event 100384) matches neither catalog, so it is an
    unmatched-row example rather than a trace.
- Everything runs on `docker compose up`, using `depends_on:
  service_completed_successfully`.

## Step 7: Athena (planned)

- Register the curated tables in Glue.
- Create ≥3 views: recall rate by category × NOVA; top missed allergens; brand owners
  with repeat allergen recalls.
- Results and screenshots go in the slide deck.
