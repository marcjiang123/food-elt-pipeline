"""Cut the Open Food Facts product dump down to the US products and the fields
this project uses.

    python3 scripts/make_off_subset.py data/source/off/openfoodfacts-products.jsonl.gz data/subset/off_us

The full dump (openfoodfacts-products.jsonl.gz, ~14 GB compressed, ~26 KB of
JSON per product) is far larger than the project needs. This runs once, before
the source systems are loaded, and its output is the dataset the pipeline
treats as "Open Food Facts". It streams the dump line by line and never
decompresses it to disk.

Scoping decisions (record these in the report):
- Rows: products whose countries_tags include en:united-states, because
  FoodData Central's branded foods are US products. Rows are NOT filtered on
  whether their barcode appears in FoodData Central: the unmatched rows are
  part of what Step 5 measures.
- Columns: KEEP_FIELDS below. Nested objects (nutriments) and arrays (*_tags)
  are kept as they are, so the cleaning step still flattens and explodes them.
- No other change: values are written exactly as they appear in the dump.

Output: gzipped JSON Lines part files of ROWS_PER_PART records each (several
files so Spark can read them in parallel; one big .gz is a single task), plus
_subset_stats.json with the counts.
"""

import gzip
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

COUNTRY_TAG = "en:united-states"
KEEP_FIELDS = [
    "code",
    "product_name",
    "brands",
    "brand_owner",
    "quantity",
    "countries_tags",
    "categories_tags",
    "labels_tags",
    "allergens_tags",
    "additives_tags",
    "ingredients_analysis_tags",
    "ingredients_text",
    "nutriscore_grade",
    "nutriscore_score",
    "nova_group",
    "nutriments",
    "created_t",
    "last_modified_t",
]
ROWS_PER_PART = 250_000
# Cheap test on the raw bytes before paying for json.loads on a ~26 KB record.
COUNTRY_BYTES = COUNTRY_TAG.encode()


def main(src, out_dir):
    src, out_dir = Path(src), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("part-*.jsonl.gz"):
        old.unlink()  # rerunnable: a second run replaces the first, never appends

    lines = kept = bad_json = 0
    part, part_rows, out = 0, 0, None
    started = time.time()

    def next_part():
        nonlocal part, part_rows, out
        if out:
            out.close()
        out = gzip.open(out_dir / f"part-{part:05d}.jsonl.gz", "wt", encoding="utf-8")
        part, part_rows = part + 1, 0

    next_part()
    with gzip.open(src, "rb") as f:
        for line in f:
            lines += 1
            if lines % 500_000 == 0:
                print(f"  {lines:,} read, {kept:,} kept, {time.time() - started:,.0f}s", flush=True)
            if COUNTRY_BYTES not in line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                bad_json += 1
                continue
            # The byte test can match the tag elsewhere in the record; confirm it.
            if COUNTRY_TAG not in (record.get("countries_tags") or []):
                continue
            if part_rows == ROWS_PER_PART:
                next_part()
            out.write(json.dumps({k: record.get(k) for k in KEEP_FIELDS}, ensure_ascii=False) + "\n")
            part_rows += 1
            kept += 1
    out.close()

    stats = {
        "source_file": src.name,
        "source_bytes": src.stat().st_size,
        "country_filter": COUNTRY_TAG,
        "fields_kept": KEEP_FIELDS,
        "lines_read": lines,
        "lines_unparseable": bad_json,
        "records_kept": kept,
        "part_files": sorted(p.name for p in out_dir.glob("part-*.jsonl.gz")),
        "output_bytes": sum(p.stat().st_size for p in out_dir.glob("part-*.jsonl.gz")),
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "runtime_seconds": round(time.time() - started),
    }
    (out_dir / "_subset_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
