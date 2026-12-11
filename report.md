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
tables, registers them in Glue, runs validation, and creates the Athena queries.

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

## Step 6: Validation (done)

`jobs/validate.py` runs as the last Spark step of `docker compose up`. It prints the
counts below and fails the pipeline (exit 1) if any check fails. All 23 checks pass.

**Row counts, source → raw → clean → curated:**

| Source object | Source (Step 2) | Raw (manifest) | Clean table | Clean rows |
|---|---|---|---|---|
| `sources.fdc.branded_food` | 2,010,212 | 2,010,212 | `clean.fdc_product` | 2,010,212 |
| `sources.fdc.food` | 2,010,212 | 2,010,212 | `clean.fdc_product` | 2,010,212 |
| `sources.fda.food_enforcement` | 29,673 | 29,673 | `clean.fda_recall` | 29,673 |
| `off.products` | 1,011,382 | 1,011,382 | `clean.off_product` | 1,011,382 |

**Why raw and clean have the same row counts.** Each main clean table keeps exactly one
row per source record. Step 4 changes columns (types, trimming, new key columns); it never
filters rows:
- **Nothing is filtered out.** A record whose barcode can't become a GTIN-14 stays, with
  `gtin14` NULL: 60 FDC rows and 37,842 OFF rows.
- **Duplicates are flagged, not removed.** FDC publishes a new record (new `fdc_id`) each
  time a product's label data is updated, so its 2,010,212 records cover only 443,254
  distinct GTINs. The other 1,566,898 rows are older versions, kept with
  `is_dup_gtin = true` (443,254 + 1,566,898 + 60 = 2,010,212). OFF has 5 flagged
  duplicates (973,535 + 5 + 37,842 = 1,011,382). FDA has no duplicate `recall_number`.
- **The FDC join is one-to-one.** `branded_food` and `food` contain the same 2,010,212
  `fdc_id` values, each once, so joining them on `fdc_id` neither drops nor multiplies
  rows.

Row counts change only where the grain changes: in the child tables
(`clean.fda_recall_upc` 20,053: one barcode in one recall; `clean.off_product_tag`
5,228,517: one tag on one product), and in the curated tables, which keep only matched
recalls and aggregate by category × NOVA group. Duplicates are excluded at that point:
curated joins use only the `NOT is_dup_gtin` record for each GTIN.

**Why each curated table has the rows it has.** Each count follows from the clean
tables, and `validate.py` checks the parts marked ✔.

*`curated.recall_product`: 5,103 rows.* One row = one barcode from one recall that matched
an FDC or OFF product.
- It starts from `clean.fda_recall_upc`: 20,053 rows, one per barcode found in a recall's
  text. 14,950 of them match neither catalog and are left out: 20,053 − 14,950 = 5,103.
- The 5,103 rows match both catalogs (2,946), FDC only (300) or OFF only (1,857).
- They come from 3,932 recalls, because a recall that lists several products gets one row
  per product: 521 recalls give 1,692 rows, and the other 3,411 give one row each
  (3,411 + 1,692 = 5,103).
- ✔ Every row is a row of `clean.fda_recall_upc`, and no (recall, barcode) pair appears
  twice.

*`curated.category_recall_rate`: 933 rows.* One row = one FDC category × one NOVA group.
- It starts from the 443,254 current FDC products (one per barcode, duplicates excluded).
  Each is put in exactly one group: its FDC category (351 categories, plus "no
  category") × its OFF NOVA group (1–4, or NULL if OFF does not have or grade it). Only
  933 of the possible combinations contain any products.
- ✔ `products` sums to 443,254: every product is counted once, none lost or doubled.
- ✔ `recalled_products` sums to 2,954, the number of distinct FDC barcodes in
  `recall_product`. That table has 3,246 FDC-matched rows, because some products were
  recalled more than once; each product is counted once here.

*`curated.allergen_recall`: 921 rows.* One row = one allergen named in one allergen
recall, for one matched product.
- It starts from the 840 `recall_product` rows whose reason is an undeclared allergen.
  Each becomes one row per allergen its reason names (of the 9 major allergen groups):

  | Allergens named | `recall_product` rows | `allergen_recall` rows |
  |---|---|---|
  | 0 | 86 | 0 |
  | 1 | 629 | 629 |
  | 2 | 97 | 194 |
  | 3 | 16 | 48 |
  | 4 | 10 | 40 |
  | 5 | 2 | 10 |
  | **total** | **840** | **921** |

- The 86 rows with no row here name something outside the 9 groups: sulfites, food dyes
  (Yellow 5, Red 40), aspartame, coconut.
- ✔ Every row's (recall, barcode) is a row of `recall_product`, and no
  (recall, barcode, allergen) appears twice.

**Join keys:**

| Table | Key | Not null | Unique |
|---|---|---|---|
| `clean.fdc_product` | `fdc_id` | ✔ | ✔ |
| `clean.fdc_product` | `gtin14` | 60 NULL (barcode not 8–14 digits) | ✔ among `NOT is_dup_gtin` |
| `clean.off_product` | `code` / `gtin14` | `code` ✔; `gtin14` 37,842 NULL (internal OFF codes) | ✔ among `NOT is_dup_gtin` |
| `clean.fda_recall` | `recall_number` | 1 NULL, flagged `is_missing_recall_number` | ✔ |
| `clean.fda_recall` | `event_id` | ✔ | no: one event has many recalls (by design) |
| `clean.fda_recall_upc` | (`recall_number`, `event_id`, `gtin14`) | `gtin14` ✔ | ✔ |
| `curated.recall_product` | (`recall_number`, `event_id`, `gtin14`) | `gtin14` ✔ | ✔ |
| `curated.category_recall_rate` | (`branded_food_category`, `nova_group`) | NULL allowed (NULL = not in OFF) | ✔ |
| `curated.allergen_recall` | (`recall_number`, `event_id`, `gtin14`, `allergen`) | `gtin14` ✔ | ✔ |

**Three records traced by hand.** Each record was looked up in its source system (`psql`,
`mongosh`), in the raw file in S3, and in the clean and curated Iceberg tables. The
tables below show every field at every layer, side by side. The three recalls take
different paths through the join: FDC + OFF, FDC only, OFF only.

How to read the tables:
- `NULL` is SQL NULL (or JSON `null`); `''` is an empty string in Postgres.
- In the raw CSV, `""` is a quoted empty field (Postgres's `''`) and *(empty)* is an
  unquoted empty field (Postgres's NULL), so raw keeps the difference.
- Clean turns both into `NULL`, trims text, and casts types (see the Clean type column).
- `→ name` rows are columns that Step 4 derives; they have no source value.
- Long text is shortened to its first 90 characters, with its total length, except the
  FDA fields the pipeline parses (`product_description`, `code_info`, `more_code_info`,
  `reason_for_recall`), which are shown in full.

*Trace 1: F-1519-2016, Harris Teeter cookies: matches FDC and OFF, undeclared peanut.*

FDA record:

| Field | Source: Postgres `fda.food_enforcement` | Raw: `food_enforcement.csv.gz` | Clean: `clean.fda_recall` | Clean type |
|---|---|---|---|---|
| status | Terminated | Terminated | Terminated | string |
| city | Matthews | Matthews | Matthews | string |
| state | NC | NC | NC | string |
| country | United States | United States | United States | string |
| classification | Class II | Class II | Class II | string |
| openfda | {} | {} | *(dropped: `{}` in every record)* |  |
| product_type | Food | Food | Food | string |
| event_id | 73990 | 73990 | 73990 | int |
| recalling_firm | Harris Teeter | Harris Teeter | Harris Teeter | string |
| → recalling_firm_norm | — | — | harris teeter | string |
| address_1 | 701 Crestdale Rd | 701 Crestdale Rd | 701 Crestdale Rd | string |
| address_2 | `''` | `""` | `NULL` | string |
| postal_code | 28105-1700 | 28105-1700 | 28105-1700 | string |
| voluntary_mandated | Voluntary: Firm initiated | Voluntary: Firm initiated | Voluntary: Firm initiated | string |
| initial_firm_notification | E-Mail | E-Mail | E-Mail | string |
| distribution_pattern | DE, DC, GA, MD, NC, SC & VA | DE, DC, GA, MD, NC, SC & VA | DE, DC, GA, MD, NC, SC & VA | string |
| recall_number | F-1519-2016 | F-1519-2016 | F-1519-2016 | string |
| → is_missing_recall_number | — | — | `false` | boolean |
| → is_dup_recall_number | — | — | `false` | boolean |
| product_description | Gourmet White Chocolate Macadamia Cookies, UPC 0007203695132, 4 Ct (Pack 24/4 Ct) | Gourmet White Chocolate Macadamia Cookies, UPC 0007203695132, 4 Ct (Pack 24/4 Ct) | Gourmet White Chocolate Macadamia Cookies, UPC 0007203695132, 4 Ct (Pack 24/4 Ct) | string |
| product_quantity | 8048 units | 8048 units | 8048 units | string |
| reason_for_recall | Undeclared allergen; Peanut Protein | Undeclared allergen; Peanut Protein | Undeclared allergen; Peanut Protein | string |
| recall_initiation_date | 20160420 | 20160420 | 2016-04-20 | date |
| center_classification_date | 20160614 | 20160614 | 2016-06-14 | date |
| report_date | 20160622 | 20160622 | 2016-06-22 | date |
| code_info | UPC: 0007203695132 - Item # 932350 | UPC: 0007203695132 - Item # 932350 | UPC: 0007203695132 - Item # 932350 | string |
| termination_date | 20161123 | 20161123 | 2016-11-23 | date |
| more_code_info | `''` | `""` | `NULL` | string |

Barcodes found in the recall text (`clean.fda_recall_upc`):

| `code_text` (as found in the text) | `gtin14` | `valid_check_digit` |
|---|---|---|
| 0007203695132 | 00007203695132 | `true` |

FDC: four records share this barcode. Step 4 flags all but the newest (`modified_date`):

| `fdc_id` | `gtin_upc` | `gtin14` | `modified_date` | `available_date` | `is_dup_gtin` |
|---|---|---|---|---|---|
| 745276 | 07203695132 | 00007203695132 | 2019-08-30 | 2019-12-06 | `true` |
| 1410848 | 07203695132 | 00007203695132 | 2019-08-30 | 2021-02-26 | `true` |
| 1703128 | 07203695132 | 00007203695132 | 2019-08-30 | 2021-03-19 | `true` |
| 1975563 | 07203695132 | 00007203695132 | 2021-05-29 | 2021-07-29 | `false` |

The current FDC record, `fdc_id` 1975563:

| Field | Source: Postgres `fdc.branded_food` / `fdc.food` | Raw: `branded_food.csv.gz` / `food.csv.gz` | Clean: `clean.fdc_product` | Clean type |
|---|---|---|---|---|
| branded_food.fdc_id | 1975563 | 1975563 | 1975563 | int |
| food.fdc_id | 1975563 | 1975563 | *(join key with `branded_food`)* |  |
| food.description | GOURMET WHITE CHOCOLATE MACADAMIA NUT COOKIES, GOURMET WHITE CHOCOLATE MACADAMIA NUT | GOURMET WHITE CHOCOLATE MACADAMIA NUT COOKIES, GOURMET WHITE CHOCOLATE MACADAMIA NUT | GOURMET WHITE CHOCOLATE MACADAMIA NUT COOKIES, GOURMET WHITE CHOCOLATE MACADAMIA NUT | string |
| branded_food.brand_owner | Harris-Teeter Inc. | Harris-Teeter Inc. | Harris-Teeter Inc. | string |
| → brand_owner_norm | — | — | harris teeter | string |
| branded_food.brand_name | HARRIS TEETER | HARRIS TEETER | HARRIS TEETER | string |
| branded_food.subbrand_name | FRESH FOODS MARKET | FRESH FOODS MARKET | FRESH FOODS MARKET | string |
| branded_food.gtin_upc | 07203695132 | 07203695132 | 07203695132 | string |
| → gtin14 | — | — | 00007203695132 | string |
| branded_food.ingredients | BLEACHED ENRICHED FLOUR (WHEAT FLOUR, NIACIN, REDUCED IRON, THIAMINE MONONITRATE, RIBOFLAV… (571 chars) | BLEACHED ENRICHED FLOUR (WHEAT FLOUR, NIACIN, REDUCED IRON, THIAMINE MONONITRATE, RIBOFLAV… (571 chars) | BLEACHED ENRICHED FLOUR (WHEAT FLOUR, NIACIN, REDUCED IRON, THIAMINE MONONITRATE, RIBOFLAV… (571 chars) | string |
| branded_food.not_a_significant_source_of | `''` | `""` | `NULL` | string |
| branded_food.serving_size | 113.0 | 113.0 | 113.0 | double |
| branded_food.serving_size_unit | g | g | g | string |
| branded_food.household_serving_fulltext | 1 COOKIE | 1 COOKIE | 1 COOKIE | string |
| branded_food.branded_food_category | Cookies & Biscuits | Cookies & Biscuits | Cookies & Biscuits | string |
| branded_food.data_source | LI | LI | LI | string |
| branded_food.package_weight | 16 oz/1 lbs/453 g | 16 oz/1 lbs/453 g | 16 oz/1 lbs/453 g | string |
| branded_food.modified_date | 2021-05-29 | 2021-05-29 | 2021-05-29 | date |
| branded_food.available_date | 2021-07-29 | 2021-07-29 | 2021-07-29 | date |
| branded_food.discontinued_date | `''` | `""` | `NULL` | date |
| branded_food.market_country | United States | United States | United States | string |
| branded_food.trade_channel | `''` | `""` | `NULL` | string |
| branded_food.preparation_state_code | `''` | `""` | `NULL` | string |
| branded_food.short_description | `''` | `""` | `NULL` | string |
| branded_food.material_code | `''` | `""` | `NULL` | string |
| food.data_type | branded_food | branded_food | branded_food | string |
| food.publication_date | 2021-07-29 | 2021-07-29 | 2021-07-29 | date |
| food.food_category_id | `''` | `""` | *(dropped: empty in every row)* |  |
| food.market_country | United States | United States | *(not kept: same as `branded_food.market_country`)* |  |
| food.trade_channel | `''` | `""` | *(not kept: `branded_food.trade_channel` used)* |  |
| food.microbe_data | [{"min_value":null,"uom":null,"microbe_method":null,"microbe_code":null}] | [{"min_value":null,"uom":null,"microbe_method":null,"microbe_code":null}] | *(dropped: placeholder in all but 17 rows)* |  |
| → is_dup_gtin | — | — | `false` | boolean |

OFF product `0007203695132`:

| Field | Source: MongoDB `off.products` | Raw: `products.jsonl.gz` | Clean: `clean.off_product` (+ `off_product_tag`) | Clean type |
|---|---|---|---|---|
| code | 0007203695132 | "0007203695132" | 0007203695132 | string |
| → gtin14 | — | — | 00007203695132 | string |
| product_name | White chocolate macadamia nut gourmet cookies, white chocolate macadamia nut | "White chocolate macadamia nut gourmet cookies, white chocolate macadamia nut" | White chocolate macadamia nut gourmet cookies, white chocolate macadamia nut | string |
| brands | `NULL` | null | `NULL` | string |
| brand_owner | Harris-Teeter Inc. | "Harris-Teeter Inc." | Harris-Teeter Inc. | string |
| → brand_owner_norm | — | — | harris teeter | string |
| quantity | `NULL` | null | `NULL` | string |
| ingredients_text | Bleached enriched flour (wheat flour, niacin, reduced iron, thiamine mononitrate, riboflav… (571 chars) | "Bleached enriched flour (wheat flour, niacin, reduced iron, thiamine mononitrate, riboflav… (571 chars)" | Bleached enriched flour (wheat flour, niacin, reduced iron, thiamine mononitrate, riboflav… (571 chars) | string |
| nutriscore_grade | e | "e" | e | string |
| nutriscore_score | 30 | 30 | 30 | int |
| nova_group | 4 | 4 | 4 | int |
| countries_tags | ["en:united-states"] | ["en:united-states"] | *(not kept: `en:united-states` in every record, the subset filter)* |  |
| categories_tags | ["en:snacks", "en:sweet-snacks", "en:biscuits-and-cakes", "en:biscuits"] | ["en:snacks", "en:sweet-snacks", "en:biscuits-and-cakes", "en:biscuits"] | 4 rows in `clean.off_product_tag`: en:snacks, en:sweet-snacks, en:biscuits-and-cakes, en:biscuits | string per row |
| labels_tags | `NULL` | null | 0 rows in `clean.off_product_tag` | string per row |
| allergens_tags | ["en:eggs", "en:gluten", "en:milk", "en:nuts", "en:soybeans"] | ["en:eggs", "en:gluten", "en:milk", "en:nuts", "en:soybeans"] | 5 rows in `clean.off_product_tag`: en:eggs, en:gluten, en:milk, en:nuts, en:soybeans | string per row |
| additives_tags | ["en:e322", "en:e322i", "en:e330", "en:e450", "en:e450i", "en:e500", "en:e500ii"] | ["en:e322", "en:e322i", "en:e330", "en:e450", "en:e450i", "en:e500", "en:e500ii"] | 7 rows in `clean.off_product_tag`: en:e322, en:e322i, en:e330, en:e450, en:e450i, en:e500, en:e500ii | string per row |
| ingredients_analysis_tags | ["en:palm-oil", "en:non-vegan", "en:vegetarian-status-unknown"] | ["en:palm-oil", "en:non-vegan", "en:vegetarian-status-unknown"] | 3 rows in `clean.off_product_tag`: en:palm-oil, en:non-vegan, en:vegetarian-status-unknown | string per row |
| nutriments.energy-kcal_100g → energy_kcal_100g | 460 | 460 | 460.0 | double |
| nutriments.fat_100g → fat_100g | 22.12 | 22.12 | 22.12 | double |
| nutriments.saturated-fat_100g → saturated_fat_100g | 10.62 | 10.62 | 10.62 | double |
| nutriments.carbohydrates_100g → carbohydrates_100g | 61.06 | 61.06 | 61.06 | double |
| nutriments.sugars_100g → sugars_100g | 38.05 | 38.05 | 38.05 | double |
| nutriments.fiber_100g → fiber_100g | 0.9 | 0.9 | 0.9 | double |
| nutriments.proteins_100g → proteins_100g | 4.42 | 4.42 | 4.42 | double |
| nutriments.salt_100g → salt_100g | 0.8625 | 0.8625 | 0.8625 | double |
| nutriments.sodium_100g → sodium_100g | 0.34500000000000003 | 0.34500000000000003 | 0.34500000000000003 | double |
| nutriments (other keys) | 81 more keys | 81 more keys | *(not kept)* |  |
| created_t → created_at | 1587675611 | 1587675611 | 2020-04-23 21:00:11 | timestamp |
| last_modified_t → last_modified_at | 1728039758 | 1728039758 | 2024-10-04 11:02:38 | timestamp |
| → is_dup_gtin | — | — | `false` | boolean |

FDC stores the barcode as 11 digits (`07203695132`) and OFF as 13 (`0007203695132`); both
become `00007203695132` and meet in the join.

Curated: `curated.recall_product` (one row: this barcode in this recall):

| Column | Value | Type | Comes from |
|---|---|---|---|
| gtin14 | 00007203695132 | string | `clean.fda_recall_upc.gtin14`: the join key |
| recall_number | F-1519-2016 | string | `clean.fda_recall` |
| event_id | 73990 | int | `clean.fda_recall` |
| classification | Class II | string | `clean.fda_recall` |
| status | Terminated | string | `clean.fda_recall` |
| recall_initiation_date | 2016-04-20 | date | `clean.fda_recall` |
| recall_year | 2016 | int | year of `recall_initiation_date` |
| recalling_firm | Harris Teeter | string | `clean.fda_recall` |
| product_description | Gourmet White Chocolate Macadamia Cookies, UPC 0007203695132, 4 Ct (Pack 24/4 Ct) | string | `clean.fda_recall` |
| reason_for_recall | Undeclared allergen; Peanut Protein | string | `clean.fda_recall` |
| reason_category | allergen | string | keyword match on `reason_for_recall` |
| valid_check_digit | `true` | boolean | `clean.fda_recall_upc` |
| fdc_id | 1975563 | int | `clean.fdc_product` (current record for the GTIN) |
| fdc_description | GOURMET WHITE CHOCOLATE MACADAMIA NUT COOKIES, GOURMET WHITE CHOCOLATE MACADAMIA NUT | string | `clean.fdc_product.description` |
| brand_owner | Harris-Teeter Inc. | string | `clean.fdc_product` |
| branded_food_category | Cookies & Biscuits | string | `clean.fdc_product` |
| fdc_ingredients | BLEACHED ENRICHED FLOUR (WHEAT FLOUR, NIACIN, REDUCED IRON, THIAMINE MONONITRATE, RIBOFLAV… (571 chars) | string | `clean.fdc_product.ingredients` |
| off_product_name | White chocolate macadamia nut gourmet cookies, white chocolate macadamia nut | string | `clean.off_product.product_name` |
| off_brands | `NULL` | string | `clean.off_product.brands` |
| nova_group | 4 | int | `clean.off_product` |
| nutriscore_grade | e | string | `clean.off_product` |
| in_off | `true` | boolean | an OFF product matched |
| in_fdc | `true` | boolean | an FDC product matched |

`curated.allergen_recall` (one row: peanut). Neither catalog's label lists peanut:

| Column | Value | Type | Comes from |
|---|---|---|---|
| recall_number | F-1519-2016 | string | `clean.fda_recall` |
| event_id | 73990 | int | `clean.fda_recall` |
| classification | Class II | string | `clean.fda_recall` |
| recall_initiation_date | 2016-04-20 | date | `clean.fda_recall` |
| recall_year | 2016 | int | year of `recall_initiation_date` |
| recalling_firm | Harris Teeter | string | `clean.fda_recall` |
| reason_for_recall | Undeclared allergen; Peanut Protein | string | `clean.fda_recall` |
| gtin14 | 00007203695132 | string | `clean.fda_recall_upc.gtin14`: the join key |
| fdc_id | 1975563 | int | `clean.fdc_product` (current record for the GTIN) |
| fdc_description | GOURMET WHITE CHOCOLATE MACADAMIA NUT COOKIES, GOURMET WHITE CHOCOLATE MACADAMIA NUT | string | `clean.fdc_product.description` |
| brand_owner | Harris-Teeter Inc. | string | `clean.fdc_product` |
| branded_food_category | Cookies & Biscuits | string | `clean.fdc_product` |
| off_product_name | White chocolate macadamia nut gourmet cookies, white chocolate macadamia nut | string | `clean.off_product.product_name` |
| allergen | peanut | string | allergen keyword found in `reason_for_recall` |
| in_fdc_ingredients | `false` | boolean | allergen keyword found in `fdc_ingredients` |
| in_off_allergen_tags | `false` | boolean | OFF `allergens` tags include it |

`curated.category_recall_rate`: the product counts in Cookies & Biscuits × NOVA 4:

| Column | Value | Type | Comes from |
|---|---|---|---|
| branded_food_category | Cookies & Biscuits | string | `clean.fdc_product` |
| nova_group | 4 | int | `clean.off_product` |
| products | 8595 | bigint | current FDC products in this category × NOVA group |
| recalled_products | 34 | bigint | of those, products with ≥ 1 matched recall |
| class_i_recalled_products | 16 | bigint | of those, with a Class I recall |
| product_recalls | 35 | bigint | sum of recalls over the products |
| recalled_per_1000_products | 3.96 | double | `recalled_products` × 1000 / `products` |

*Trace 2: F-0014-2024, Shaw's Greek salad: matches FDC only, Listeria.*

FDA record:

| Field | Source: Postgres `fda.food_enforcement` | Raw: `food_enforcement.csv.gz` | Clean: `clean.fda_recall` | Clean type |
|---|---|---|---|---|
| status | Terminated | Terminated | Terminated | string |
| city | Baltimore | Baltimore | Baltimore | string |
| state | MD | MD | MD | string |
| country | United States | United States | United States | string |
| classification | Class I | Class I | Class I | string |
| openfda | {} | {} | *(dropped: `{}` in every record)* |  |
| product_type | Food | Food | Food | string |
| event_id | 91653 | 91653 | 91653 | int |
| recalling_firm | FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine | FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine | FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine | string |
| → recalling_firm_norm | — | — | fresh ideation food group dba fresh creative cuisine | string |
| address_1 | 2800 Wegworth Ln | 2800 Wegworth Ln | 2800 Wegworth Ln | string |
| address_2 | N/A | N/A | N/A | string |
| postal_code | 21230-3300 | 21230-3300 | 21230-3300 | string |
| voluntary_mandated | Voluntary: Firm initiated | Voluntary: Firm initiated | Voluntary: Firm initiated | string |
| initial_firm_notification | Press Release | Press Release | Press Release | string |
| distribution_pattern | The recalled product was distributed to the following states: MD, PA, DE, NY, DC, NJ, NC, CT, SC, VA, MA . | The recalled product was distributed to the following states: MD, PA, DE, NY, DC, NJ, NC, CT, SC, VA, MA . | The recalled product was distributed to the following states: MD, PA, DE, NY, DC, NJ, NC, CT, SC, VA, MA . | string |
| recall_number | F-0014-2024 | F-0014-2024 | F-0014-2024 | string |
| → is_missing_recall_number | — | — | `false` | boolean |
| → is_dup_recall_number | — | — | `false` | boolean |
| product_description | Shaw's, Greek Salad with dressing, Net . Wt. 8.75 Oz. Single Serving, Keep refrigerated | Shaw's, Greek Salad with dressing, Net . Wt. 8.75 Oz. Single Serving, Keep refrigerated | Shaw's, Greek Salad with dressing, Net . Wt. 8.75 Oz. Single Serving, Keep refrigerated | string |
| product_quantity | 455 | 455 | 455 | string |
| reason_for_recall | On 02/03/2023, FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine of Baltimore, MD is  initiating a recall of  various products sold from January 24, 2023 through January 30, 2023 because the products have the potential to be contaminated with Listeria monocytogenes . | On 02/03/2023, FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine of Baltimore, MD is  initiating a recall of  various products sold from January 24, 2023 through January 30, 2023 because the products have the potential to be contaminated with Listeria monocytogenes . | On 02/03/2023, FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine of Baltimore, MD is  initiating a recall of  various products sold from January 24, 2023 through January 30, 2023 because the products have the potential to be contaminated with Listeria monocytogenes . | string |
| recall_initiation_date | 20230203 | 20230203 | 2023-02-03 | date |
| center_classification_date | 20231017 | 20231017 | 2023-10-17 | date |
| report_date | 20230322 | 20230322 | 2023-03-22 | date |
| code_info | UPC Code : 813141022622 | UPC Code : 813141022622 | UPC Code : 813141022622 | string |
| termination_date | 20231017 | 20231017 | 2023-10-17 | date |
| more_code_info | `NULL` | *(empty)* | `NULL` | string |

Barcodes found in the recall text:

| `code_text` (as found in the text) | `gtin14` | `valid_check_digit` |
|---|---|---|
| 813141022622 | 00813141022622 | `true` |

FDC: three records share this barcode. Two tie on `modified_date`, so the later
`available_date` decides:

| `fdc_id` | `gtin_upc` | `gtin14` | `modified_date` | `available_date` | `is_dup_gtin` |
|---|---|---|---|---|---|
| 2194833 | 813141022622 | 00813141022622 | 2021-10-21 | 2021-12-01 | `true` |
| 2203665 | 813141022622 | 00813141022622 | 2021-11-09 | 2021-12-30 | `true` |
| 2215122 | 813141022622 | 00813141022622 | 2021-11-09 | 2022-01-06 | `false` |

The current FDC record, `fdc_id` 2215122:

| Field | Source: Postgres `fdc.branded_food` / `fdc.food` | Raw: `branded_food.csv.gz` / `food.csv.gz` | Clean: `clean.fdc_product` | Clean type |
|---|---|---|---|---|
| branded_food.fdc_id | 2215122 | 2215122 | 2215122 | int |
| food.fdc_id | 2215122 | 2215122 | *(join key with `branded_food`)* |  |
| food.description | GREEK SALAD W/DRESSING, GREEK | GREEK SALAD W/DRESSING, GREEK | GREEK SALAD W/DRESSING, GREEK | string |
| branded_food.brand_owner | FRESH IDEATION FOOD GROUP LLC | FRESH IDEATION FOOD GROUP LLC | FRESH IDEATION FOOD GROUP LLC | string |
| → brand_owner_norm | — | — | fresh ideation food group | string |
| branded_food.brand_name | `''` | `""` | `NULL` | string |
| branded_food.subbrand_name | `''` | `""` | `NULL` | string |
| branded_food.gtin_upc | 813141022622 | 813141022622 | 813141022622 | string |
| → gtin14 | — | — | 00813141022622 | string |
| branded_food.ingredients | INGREDIENTS: LETTUCE BLEND (ARCADIAN LETTUCE BLEND (RED LEAF, GREEN LEAF): LETTUCE; KALE);… (631 chars) | INGREDIENTS: LETTUCE BLEND (ARCADIAN LETTUCE BLEND (RED LEAF, GREEN LEAF): LETTUCE; KALE);… (631 chars) | INGREDIENTS: LETTUCE BLEND (ARCADIAN LETTUCE BLEND (RED LEAF, GREEN LEAF): LETTUCE; KALE);… (631 chars) | string |
| branded_food.not_a_significant_source_of | `''` | `""` | `NULL` | string |
| branded_food.serving_size | 274.0 | 274.0 | 274.0 | double |
| branded_food.serving_size_unit | g | g | g | string |
| branded_food.household_serving_fulltext | 9 13/20 ONZ | 9 13/20 ONZ | 9 13/20 ONZ | string |
| branded_food.branded_food_category | Pickles, Olives, Peppers & Relishes | Pickles, Olives, Peppers & Relishes | Pickles, Olives, Peppers & Relishes | string |
| branded_food.data_source | LI | LI | LI | string |
| branded_food.package_weight | 8.6 oz/244 g | 8.6 oz/244 g | 8.6 oz/244 g | string |
| branded_food.modified_date | 2021-11-09 | 2021-11-09 | 2021-11-09 | date |
| branded_food.available_date | 2022-01-06 | 2022-01-06 | 2022-01-06 | date |
| branded_food.discontinued_date | `''` | `""` | `NULL` | date |
| branded_food.market_country | United States | United States | United States | string |
| branded_food.trade_channel | `''` | `""` | `NULL` | string |
| branded_food.preparation_state_code | `''` | `""` | `NULL` | string |
| branded_food.short_description | `''` | `""` | `NULL` | string |
| branded_food.material_code | `''` | `""` | `NULL` | string |
| food.data_type | branded_food | branded_food | branded_food | string |
| food.publication_date | 2022-01-06 | 2022-01-06 | 2022-01-06 | date |
| food.food_category_id | `''` | `""` | *(dropped: empty in every row)* |  |
| food.market_country | United States | United States | *(not kept: same as `branded_food.market_country`)* |  |
| food.trade_channel | `''` | `""` | *(not kept: `branded_food.trade_channel` used)* |  |
| food.microbe_data | [{"min_value":null,"uom":null,"microbe_method":null,"microbe_code":null}] | [{"min_value":null,"uom":null,"microbe_method":null,"microbe_code":null}] | *(dropped: placeholder in all but 17 rows)* |  |
| → is_dup_gtin | — | — | `false` | boolean |

OFF: no document has this barcode (`db.products.countDocuments({code: /813141022622$/})` = 0).

Curated: `curated.recall_product` (`in_off` false, so the OFF columns are NULL):

| Column | Value | Type | Comes from |
|---|---|---|---|
| gtin14 | 00813141022622 | string | `clean.fda_recall_upc.gtin14`: the join key |
| recall_number | F-0014-2024 | string | `clean.fda_recall` |
| event_id | 91653 | int | `clean.fda_recall` |
| classification | Class I | string | `clean.fda_recall` |
| status | Terminated | string | `clean.fda_recall` |
| recall_initiation_date | 2023-02-03 | date | `clean.fda_recall` |
| recall_year | 2023 | int | year of `recall_initiation_date` |
| recalling_firm | FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine | string | `clean.fda_recall` |
| product_description | Shaw's, Greek Salad with dressing, Net . Wt. 8.75 Oz. Single Serving, Keep refrigerated | string | `clean.fda_recall` |
| reason_for_recall | On 02/03/2023, FRESH IDEATION FOOD GROUP, LLC dba Fresh Creative Cuisine of Baltimore, MD… (275 chars) | string | `clean.fda_recall` |
| reason_category | listeria | string | keyword match on `reason_for_recall` |
| valid_check_digit | `true` | boolean | `clean.fda_recall_upc` |
| fdc_id | 2215122 | int | `clean.fdc_product` (current record for the GTIN) |
| fdc_description | GREEK SALAD W/DRESSING, GREEK | string | `clean.fdc_product.description` |
| brand_owner | FRESH IDEATION FOOD GROUP LLC | string | `clean.fdc_product` |
| branded_food_category | Pickles, Olives, Peppers & Relishes | string | `clean.fdc_product` |
| fdc_ingredients | INGREDIENTS: LETTUCE BLEND (ARCADIAN LETTUCE BLEND (RED LEAF, GREEN LEAF): LETTUCE; KALE);… (631 chars) | string | `clean.fdc_product.ingredients` |
| off_product_name | `NULL` | string | `clean.off_product.product_name` |
| off_brands | `NULL` | string | `clean.off_product.brands` |
| nova_group | `NULL` | int | `clean.off_product` |
| nutriscore_grade | `NULL` | string | `clean.off_product` |
| in_off | `false` | boolean | an OFF product matched |
| in_fdc | `true` | boolean | an FDC product matched |

`curated.category_recall_rate`: counted in Pickles, Olives, Peppers & Relishes × NOVA NULL
(NULL because the product is not in OFF). No `allergen_recall` row: not an allergen recall.

| Column | Value | Type | Comes from |
|---|---|---|---|
| branded_food_category | Pickles, Olives, Peppers & Relishes | string | `clean.fdc_product` |
| nova_group | `NULL` | int | `clean.off_product` |
| products | 2389 | bigint | current FDC products in this category × NOVA group |
| recalled_products | 9 | bigint | of those, products with ≥ 1 matched recall |
| class_i_recalled_products | 7 | bigint | of those, with a Class I recall |
| product_recalls | 14 | bigint | sum of recalls over the products |
| recalled_per_1000_products | 3.77 | double | `recalled_products` × 1000 / `products` |

*Trace 3: F-0009-2022, kale sold under three brands: matches OFF only; one recall becomes three rows.*

FDA record:

| Field | Source: Postgres `fda.food_enforcement` | Raw: `food_enforcement.csv.gz` | Clean: `clean.fda_recall` | Clean type |
|---|---|---|---|---|
| status | Completed | Completed | Completed | string |
| city | Norman Park | Norman Park | Norman Park | string |
| state | GA | GA | GA | string |
| country | United States | United States | United States | string |
| classification | Class I | Class I | Class I | string |
| openfda | {} | {} | *(dropped: `{}` in every record)* |  |
| product_type | Food | Food | Food | string |
| event_id | 88689 | 88689 | 88689 | int |
| recalling_firm | Terry and Joe Baker Farms, Llc dba Baker Farms | Terry and Joe Baker Farms, Llc dba Baker Farms | Terry and Joe Baker Farms, Llc dba Baker Farms | string |
| → recalling_firm_norm | — | — | terry and joe baker farms dba baker farms | string |
| address_1 | 3667 Ellenton Norman Park Rd | 3667 Ellenton Norman Park Rd | 3667 Ellenton Norman Park Rd | string |
| address_2 | `''` | `""` | `NULL` | string |
| postal_code | 31771-5025 | 31771-5025 | 31771-5025 | string |
| voluntary_mandated | Voluntary: Firm initiated | Voluntary: Firm initiated | Voluntary: Firm initiated | string |
| initial_firm_notification | Two or more of the following: Email, Fax, Letter, Press Release, Telephone, Visit | Two or more of the following: Email, Fax, Letter, Press Release, Telephone, Visit | Two or more of the following: Email, Fax, Letter, Press Release, Telephone, Visit | string |
| distribution_pattern | Product was shipped to the following states: AL, AR, FL, GA, KS, MO, MS, NC, NY, OH & VA. | Product was shipped to the following states: AL, AR, FL, GA, KS, MO, MS, NC, NY, OH & VA. | Product was shipped to the following states: AL, AR, FL, GA, KS, MO, MS, NC, NY, OH & VA. | string |
| recall_number | F-0009-2022 | F-0009-2022 | F-0009-2022 | string |
| → is_missing_recall_number | — | — | `false` | boolean |
| → is_dup_recall_number | — | — | `false` | boolean |
| product_description | KALE NET WT 16 OZ (1 LB) 454g Sold under the following brand names: Baker Farms 3667 Ellenton Norman Park Road, Norman Park GA 31771 UPC 8 13098 02001 6; Kroger DISTRIBUTED BY THE KROGER CO. CINCINNATI, OHIO 45202 UPC 0 11110 18170 1 & SEG Grocers DISTRIBUTED BY: SOUTHEASTERN GROCERS 8928 PROMINENCE PKWY #200, JACKSONVILLE, FL 32256 UPC 0 38259 11482 7 | KALE NET WT 16 OZ (1 LB) 454g Sold under the following brand names: Baker Farms 3667 Ellenton Norman Park Road, Norman Park GA 31771 UPC 8 13098 02001 6; Kroger DISTRIBUTED BY THE KROGER CO. CINCINNATI, OHIO 45202 UPC 0 11110 18170 1 & SEG Grocers DISTRIBUTED BY: SOUTHEASTERN GROCERS 8928 PROMINENCE PKWY #200, JACKSONVILLE, FL 32256 UPC 0 38259 11482 7 | KALE NET WT 16 OZ (1 LB) 454g Sold under the following brand names: Baker Farms 3667 Ellenton Norman Park Road, Norman Park GA 31771 UPC 8 13098 02001 6; Kroger DISTRIBUTED BY THE KROGER CO. CINCINNATI, OHIO 45202 UPC 0 11110 18170 1 & SEG Grocers DISTRIBUTED BY: SOUTHEASTERN GROCERS 8928 PROMINENCE PKWY #200, JACKSONVILLE, FL 32256 UPC 0 38259 11482 7 | string |
| product_quantity | 891cs/8/1lb bags | 891cs/8/1lb bags | 891cs/8/1lb bags | string |
| reason_for_recall | The firm was notified by one of their customers that during a random testing by ODA the product test positive for Listeria monocytogenes. | The firm was notified by one of their customers that during a random testing by ODA the product test positive for Listeria monocytogenes. | The firm was notified by one of their customers that during a random testing by ODA the product test positive for Listeria monocytogenes. | string |
| recall_initiation_date | 20210915 | 20210915 | 2021-09-15 | date |
| center_classification_date | 20211005 | 20211005 | 2021-10-05 | date |
| report_date | 20211013 | 20211013 | 2021-10-13 | date |
| code_info | BEST BY 09-18-2021 107020-21832 | BEST BY 09-18-2021 107020-21832 | BEST BY 09-18-2021 107020-21832 | string |
| termination_date | `NULL` | *(empty)* | `NULL` | date |
| more_code_info | `''` | `""` | `NULL` | string |

Three barcodes found in `product_description`, written with spaces; Step 4 keeps the digits
and pads them to 14:

| `code_text` (as found in the text) | `gtin14` | `valid_check_digit` |
|---|---|---|
| 0 11110 18170 1 | 00011110181701 | `true` |
| 0 38259 11482 7 | 00038259114827 | `true` |
| 8 13098 02001 6 | 00813098020016 | `true` |

FDC: none of the three barcodes is in `fdc.branded_food`.

OFF: all three are. The NOVA-graded one in full, `0038259114827`:

| Field | Source: MongoDB `off.products` | Raw: `products.jsonl.gz` | Clean: `clean.off_product` (+ `off_product_tag`) | Clean type |
|---|---|---|---|---|
| code | 0038259114827 | "0038259114827" | 0038259114827 | string |
| → gtin14 | — | — | 00038259114827 | string |
| product_name | Kale | "Kale" | Kale | string |
| brands | Southeastern Grocers | "Southeastern Grocers" | Southeastern Grocers | string |
| brand_owner | `NULL` | null | `NULL` | string |
| → brand_owner_norm | — | — | `NULL` | string |
| quantity | 454g | "454g" | 454g | string |
| ingredients_text | Kale | "Kale" | Kale | string |
| nutriscore_grade | a | "a" | a | string |
| nutriscore_score | -6 | -6 | -6 | int |
| nova_group | 1 | 1 | 1 | int |
| countries_tags | ["en:united-states"] | ["en:united-states"] | *(not kept: `en:united-states` in every record, the subset filter)* |  |
| categories_tags | ["en:plant-based-foods-and-beverages", "en:plant-based-foods", "en:fruits-and-vegetables-b… (131 chars) | ["en:plant-based-foods-and-beverages", "en:plant-based-foods", "en:fruits-and-vegetables-b… (131 chars) | 4 rows in `clean.off_product_tag`: en:plant-based-foods-and-beverages, en:plant-based-foods, en:fruits-and-vegetables-based-f… (121 chars) | string per row |
| labels_tags | [] | [] | 0 rows in `clean.off_product_tag` | string per row |
| allergens_tags | [] | [] | 0 rows in `clean.off_product_tag` | string per row |
| additives_tags | [] | [] | 0 rows in `clean.off_product_tag` | string per row |
| ingredients_analysis_tags | ["en:palm-oil-free", "en:vegan", "en:vegetarian"] | ["en:palm-oil-free", "en:vegan", "en:vegetarian"] | 3 rows in `clean.off_product_tag`: en:palm-oil-free, en:vegan, en:vegetarian | string per row |
| nutriments.energy-kcal_100g → energy_kcal_100g | 55.3 | 55.3 | 55.3 | double |
| nutriments.fat_100g → fat_100g | 0 | 0 | 0.0 | double |
| nutriments.saturated-fat_100g → saturated_fat_100g | 0 | 0 | 0.0 | double |
| nutriments.carbohydrates_100g → carbohydrates_100g | 11.8 | 11.8 | 11.8 | double |
| nutriments.sugars_100g → sugars_100g | 0 | 0 | 0.0 | double |
| nutriments.fiber_100g → fiber_100g | 1.65 | 1.65 | 1.65 | double |
| nutriments.proteins_100g → proteins_100g | 3.29 | 3.29 | 3.29 | double |
| nutriments.salt_100g → salt_100g | 0.121 | 0.121 | 0.121 | double |
| nutriments.sodium_100g → sodium_100g | 0.0482 | 0.0482 | 0.0482 | double |
| nutriments (other keys) | 56 more keys | 56 more keys | *(not kept)* |  |
| created_t → created_at | 1627595303 | 1627595303 | 2021-07-29 21:48:23 | timestamp |
| last_modified_t → last_modified_at | 1684694250 | 1684694250 | 2023-05-21 18:37:30 | timestamp |
| → is_dup_gtin | — | — | `false` | boolean |

The other two, key fields only (OFF's `unknown` Nutri-Score becomes NULL):

| `code` | → `gtin14` | `product_name` | `brands` | `nova_group` source → clean | `nutriscore_grade` source → clean |
|---|---|---|---|---|---|
| 0813098020016 | 00813098020016 | KALE | Baker Farms | `NULL` → `NULL` | unknown → `NULL` |
| 0011110181701 | 00011110181701 | Kale bag | Kroger, The Kroger Co. | `NULL` → `NULL` | unknown → `NULL` |

Curated: `curated.recall_product`, three rows (`in_fdc` false, so the FDC columns are NULL).
Not in `category_recall_rate`, whose products are FDC products, and not an allergen recall:

| Column | `00011110181701` | `00038259114827` | `00813098020016` | Type | Comes from |
|---|---|---|---|---|---|
| gtin14 | 00011110181701 | 00038259114827 | 00813098020016 | string | `clean.fda_recall_upc.gtin14`: the join key |
| recall_number | F-0009-2022 | F-0009-2022 | F-0009-2022 | string | `clean.fda_recall` |
| event_id | 88689 | 88689 | 88689 | int | `clean.fda_recall` |
| classification | Class I | Class I | Class I | string | `clean.fda_recall` |
| status | Completed | Completed | Completed | string | `clean.fda_recall` |
| recall_initiation_date | 2021-09-15 | 2021-09-15 | 2021-09-15 | date | `clean.fda_recall` |
| recall_year | 2021 | 2021 | 2021 | int | year of `recall_initiation_date` |
| recalling_firm | Terry and Joe Baker Farms, Llc dba Baker Farms | Terry and Joe Baker Farms, Llc dba Baker Farms | Terry and Joe Baker Farms, Llc dba Baker Farms | string | `clean.fda_recall` |
| product_description | KALE NET WT 16 OZ (1 LB) 454g Sold under the following brand names: Baker Farms 3667 Ellen… (354 chars) | KALE NET WT 16 OZ (1 LB) 454g Sold under the following brand names: Baker Farms 3667 Ellen… (354 chars) | KALE NET WT 16 OZ (1 LB) 454g Sold under the following brand names: Baker Farms 3667 Ellen… (354 chars) | string | `clean.fda_recall` |
| reason_for_recall | The firm was notified by one of their customers that during a random testing by ODA the pr… (137 chars) | The firm was notified by one of their customers that during a random testing by ODA the pr… (137 chars) | The firm was notified by one of their customers that during a random testing by ODA the pr… (137 chars) | string | `clean.fda_recall` |
| reason_category | listeria | listeria | listeria | string | keyword match on `reason_for_recall` |
| valid_check_digit | `true` | `true` | `true` | boolean | `clean.fda_recall_upc` |
| fdc_id | `NULL` | `NULL` | `NULL` | int | `clean.fdc_product` (current record for the GTIN) |
| fdc_description | `NULL` | `NULL` | `NULL` | string | `clean.fdc_product.description` |
| brand_owner | `NULL` | `NULL` | `NULL` | string | `clean.fdc_product` |
| branded_food_category | `NULL` | `NULL` | `NULL` | string | `clean.fdc_product` |
| fdc_ingredients | `NULL` | `NULL` | `NULL` | string | `clean.fdc_product.ingredients` |
| off_product_name | Kale bag | Kale | KALE | string | `clean.off_product.product_name` |
| off_brands | Kroger, The Kroger Co. | Southeastern Grocers | Baker Farms | string | `clean.off_product.brands` |
| nova_group | `NULL` | 1 | `NULL` | int | `clean.off_product` |
| nutriscore_grade | `NULL` | a | `NULL` | string | `clean.off_product` |
| in_off | `true` | `true` | `true` | boolean | an OFF product matched |
| in_fdc | `false` | `false` | `false` | boolean | an FDC product matched |

**Runs on `docker compose up`.** Tested 2026-12-10 from a cold start
(`docker compose down -v`, which also deletes the S3 lake and the MongoDB volume, then
`docker compose up -d --build`). Everything ran with no manual step and all checks passed,
in about 13.5 minutes:

| Stage | Container | Time |
|---|---|---|
| Step 2: create RDS instance, load Postgres + MongoDB | `ingest` | 4.4 min |
| Step 3: extract to `raw/` | `ingest` | 4.8 min |
| Step 4: clean | `spark-iceberg` | 3.0 min |
| Step 5: curate | `spark-iceberg` | 0.6 min |
| Step 6: validate | `spark-iceberg` | 0.5 min |

Order is enforced by `depends_on`: `ingest` waits for `floci` and `mongo` to be healthy;
`spark-iceberg` waits for `ingest` to exit successfully, then runs
`jobs/run_pipeline.sh` (clean → curate → validate, stopping at the first failure).

## Step 7: Athena (done)

**Curated tables in the Glue Data Catalog.** Spark writes the curated tables through
Glue's Iceberg REST endpoint, so they are registered the moment they are written:
database `curated` (location `s3://food-lake/curated`) holds `recall_product`,
`category_recall_rate` and `allergen_recall`, each a Glue `EXTERNAL_TABLE` with
`table_type = ICEBERG`. Athena queries them directly; results go to
`s3://food-lake/athena-results/`.

**Saved queries, not views.** Floci's Athena accepts `CREATE VIEW` and reports success,
but does not keep the view: the next query fails with "Table … does not exist". A view
registered in Glue by hand (`TableType = VIRTUAL_VIEW`, as real Athena stores one) is
not found either. Athena saved queries (named queries) work, so Step 7 uses four of
them. `jobs/athena_queries.py` creates them (replacing earlier copies by name) and runs
each one; it is the last step of `docker compose up`, because Floci keeps saved queries
in memory. `notebooks/athena_results.ipynb` runs them again for the screenshots.

| Saved query | Answers | Reads |
|---|---|---|
| `q1_recall_rate_by_nova` | Q1: recalled products per 1,000 by NOVA group, all recalls and Class I | `category_recall_rate` |
| `q1_top_categories` | Q1: the 15 FDC categories (≥ 1,000 products) with the highest recall rate | `category_recall_rate` |
| `q2_allergen_label_check` | Q2: recalls per undeclared allergen, and whether FDC ingredients / OFF tags list it | `allergen_recall` |
| `q2_repeat_allergen_brand_owners` | Q2: FDC brand owners with more than one allergen recall | `allergen_recall` |

**Results.**

*Q1: recall rate by NOVA group (`q1_recall_rate_by_nova`).*

| NOVA group | Products | Recalled | Class I recalled | Recalled per 1,000 | Class I per 1,000 |
|---|---|---|---|---|---|
| 1 (unprocessed) | 30,749 | 355 | 193 | 11.55 | 6.28 |
| 2 (culinary ingredients) | 6,012 | 40 | 28 | 6.65 | 4.66 |
| 3 (processed) | 58,232 | 419 | 182 | 7.20 | 3.13 |
| 4 (ultra-processed) | 214,999 | 1,510 | 464 | 7.02 | 2.16 |
| not in OFF / not graded | 133,262 | 630 | 267 | 4.73 | 2.00 |

Recall risk is *not* concentrated in ultra-processed foods. Unprocessed products are
recalled most often (11.6 per 1,000) and nearly three times as often for Class I
(6.3 vs 2.2 per 1,000), because pathogen recalls (Listeria, Salmonella, E. coli) hit
fresh produce.

*Q1: highest-risk categories (`q1_top_categories`, top 5 of 15).*

| FDC category | Products | Recalled | Class I | Per 1,000 |
|---|---|---|---|---|
| Pre-Packaged Fruit & Vegetables | 6,140 | 317 | 233 | 51.63 |
| Deli Salads | 1,295 | 32 | 25 | 24.71 |
| Frozen Fruit & Fruit Juice Concentrates | 2,190 | 50 | 35 | 22.83 |
| Prepared Subs & Sandwiches | 1,073 | 24 | 20 | 22.37 |
| Other Frozen Desserts | 1,893 | 40 | 15 | 21.13 |

*Q2: undeclared allergens (`q2_allergen_label_check`).*

| Allergen | Recalls | Products | FDC lists it | FDC misses it | OFF tags it | OFF misses it |
|---|---|---|---|---|---|---|
| milk | 258 | 288 | 40 | 145 | 47 | 239 |
| tree nuts | 132 | 139 | 49 | 53 | 40 | 96 |
| soy | 127 | 135 | 29 | 43 | 34 | 98 |
| peanut | 113 | 131 | 10 | 93 | 8 | 129 |
| wheat | 86 | 90 | 16 | 30 | 13 | 77 |
| egg | 65 | 65 | 10 | 33 | 10 | 55 |
| sesame | 20 | 20 | 1 | 6 | 1 | 19 |
| fish | 16 | 16 | 3 | 6 | 0 | 15 |
| shellfish | 6 | 7 | 1 | 2 | 1 | 6 |

Milk is the most common undeclared allergen. For every allergen, the label data
usually does not list it either: of the products FDC has ingredients for, it misses
milk 145 times vs 40, and peanut 93 vs 10. So label data alone would rarely have
flagged these products. Caveat: FDC and OFF hold the product's *current* label, which
may differ from the label at recall time.

*Q2: repeat offenders (`q2_repeat_allergen_brand_owners`, top 5 of 15).*

| Brand owner (FDC) | Allergen recalls | Products | Allergens | Years |
|---|---|---|---|---|
| Meijer, Inc. | 19 | 17 | 6 | 2012–2025 |
| Wegmans Food Markets, Inc. | 9 | 8 | 3 | 2017–2025 |
| The J.M. Smucker Company | 8 | 15 | 1 | 2016 |
| Arctic Zero | 7 | 7 | 1 | 2012 |
| Hostess Brands, LLC | 7 | 9 | 1 | 2016 |

Two patterns: retailers' store brands (Meijer, Wegmans) recall repeatedly across many
allergens and years, while manufacturers (Smucker, Hostess, Arctic Zero) show one-off
bursts: several recalls for a single allergen, all in one year.
