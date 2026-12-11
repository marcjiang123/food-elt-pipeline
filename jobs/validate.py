"""Step 6: validate the pipeline's output. Fails (exit 1) if any check fails.

    spark-submit /home/iceberg/jobs/validate.py

1. Row counts per layer: source baseline -> raw manifest -> clean -> curated.
2. Join keys: not null, and unique where expected.
"""

import json

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = "food-lake"
s3 = boto3.client("s3")
failures = []


def check(name, ok, detail=""):
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{'  (' + detail + ')' if detail else ''}")
    if not ok:
        failures.append(name)


def read_json(key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())


def latest_manifest(dataset):
    """Same rule as clean.py: the newest date folder with a _manifest.json."""
    listing = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    for prefix in sorted((p["Prefix"] for p in listing.get("CommonPrefixes", [])), reverse=True):
        try:
            return read_json(f"{prefix}_manifest.json")
        except s3.exceptions.NoSuchKey:
            continue
    raise RuntimeError(f"no complete raw extract for {dataset}")


def main():
    spark = SparkSession.builder.appName("validate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    table = spark.table

    def count(name, where="true"):
        return table(name).where(where).count()

    # ---------------------------------------------------------- 1. row counts
    source = {o["object"]: o["count"] for o in read_json("baseline/source_counts.json")["objects"]}
    raw = {}
    for dataset in ["fdc", "fda", "off"]:
        for f in latest_manifest(dataset)["files"]:
            raw[f["source_object"]] = f["rows"]

    clean = {t: count(f"clean.{t}") for t in
             ["fdc_product", "fda_recall", "fda_recall_upc", "off_product", "off_product_tag"]}
    curated = {t: count(f"curated.{t}") for t in
               ["recall_product", "category_recall_rate", "allergen_recall"]}

    print("\nrow counts: source -> raw -> clean")
    flow = [
        ("sources.fdc.branded_food", "fdc_product"),
        ("sources.fdc.food", "fdc_product"),
        ("sources.fda.food_enforcement", "fda_recall"),
        ("off.products", "off_product"),
    ]
    for obj, clean_table in flow:
        print(f"  {obj:30} {source[obj]:>11,} -> {raw[obj]:>11,} -> clean.{clean_table:16} {clean[clean_table]:>11,}")
    print("  child tables:  " + ", ".join(f"clean.{t} {clean[t]:,}" for t in ["fda_recall_upc", "off_product_tag"]))
    print("  curated:       " + ", ".join(f"curated.{t} {n:,}" for t, n in curated.items()))

    print("\nrow count checks")
    for obj, clean_table in flow:
        check(f"{obj}: source = raw = clean.{clean_table}",
              source[obj] == raw[obj] == clean[clean_table],
              f"{source[obj]:,} / {raw[obj]:,} / {clean[clean_table]:,}")

    current_fdc = count("clean.fdc_product", "NOT is_dup_gtin AND gtin14 IS NOT NULL")
    q1_products = table("curated.category_recall_rate").agg(F.sum("products")).first()[0]
    check("category_recall_rate.products sums to the current FDC products (one per GTIN)",
          q1_products == current_fdc, f"{q1_products:,} vs {current_fdc:,}")

    recalled_fdc = table("curated.recall_product").where("in_fdc").select("gtin14").distinct().count()
    q1_recalled = table("curated.category_recall_rate").agg(F.sum("recalled_products")).first()[0]
    check("category_recall_rate.recalled_products sums to the recalled FDC GTINs",
          q1_recalled == recalled_fdc, f"{q1_recalled:,} vs {recalled_fdc:,}")

    keys = ["recall_number", "event_id", "gtin14"]
    orphans = table("curated.recall_product").select(keys).exceptAll(table("clean.fda_recall_upc").select(keys)).count()
    check("every recall_product row comes from a clean.fda_recall_upc row", orphans == 0, f"{orphans:,} orphans")
    orphans = (table("curated.allergen_recall").select(keys).distinct()
               .exceptAll(table("curated.recall_product").select(keys)).count())
    check("every allergen_recall row comes from a recall_product row", orphans == 0, f"{orphans:,} orphans")

    # ------------------------------------------------------------ 2. join keys
    def nulls(name, column, where="true"):
        return count(name, f"({where}) AND {column} IS NULL")

    def duplicates(name, columns, where="true"):
        """Rows beyond the first for each key value. NULLs count as one value, as in GROUP BY."""
        df = table(name).where(where)
        return df.count() - df.select(columns).distinct().count()

    print("\njoin key checks")
    n = nulls("clean.fdc_product", "fdc_id")
    check("clean.fdc_product.fdc_id not null", n == 0, f"{n:,} null")
    n = duplicates("clean.fdc_product", ["fdc_id"])
    check("clean.fdc_product.fdc_id unique", n == 0, f"{n:,} duplicates")
    n = duplicates("clean.fdc_product", ["gtin14"], "gtin14 IS NOT NULL AND NOT is_dup_gtin")
    check("clean.fdc_product.gtin14 unique among NOT is_dup_gtin", n == 0, f"{n:,} duplicates")
    n = nulls("clean.fdc_product", "gtin14")
    print(f"  info  clean.fdc_product.gtin14 null in {n:,} rows (barcode not 8-14 digits)")

    n = nulls("clean.off_product", "code")
    check("clean.off_product.code not null", n == 0, f"{n:,} null")
    n = duplicates("clean.off_product", ["gtin14"], "gtin14 IS NOT NULL AND NOT is_dup_gtin")
    check("clean.off_product.gtin14 unique among NOT is_dup_gtin", n == 0, f"{n:,} duplicates")
    n = nulls("clean.off_product", "gtin14")
    print(f"  info  clean.off_product.gtin14 null in {n:,} rows (barcode not 8-14 digits)")

    n = nulls("clean.fda_recall", "recall_number")
    check("clean.fda_recall.recall_number null only in the 1 flagged record",
          n == 1 == count("clean.fda_recall", "is_missing_recall_number"), f"{n:,} null")
    n = duplicates("clean.fda_recall", ["recall_number"])
    check("clean.fda_recall.recall_number unique", n == 0, f"{n:,} duplicates")
    n = nulls("clean.fda_recall", "event_id")
    check("clean.fda_recall.event_id not null", n == 0, f"{n:,} null")

    n = nulls("clean.fda_recall_upc", "gtin14")
    check("clean.fda_recall_upc.gtin14 not null", n == 0, f"{n:,} null")
    n = duplicates("clean.fda_recall_upc", keys)
    check("clean.fda_recall_upc (recall_number, event_id, gtin14) unique", n == 0, f"{n:,} duplicates")

    n = nulls("curated.recall_product", "gtin14")
    check("curated.recall_product.gtin14 not null", n == 0, f"{n:,} null")
    n = duplicates("curated.recall_product", keys)
    check("curated.recall_product (recall_number, event_id, gtin14) unique", n == 0, f"{n:,} duplicates")
    n = count("curated.recall_product", "NOT in_fdc AND NOT in_off")
    check("curated.recall_product rows all match FDC or OFF", n == 0, f"{n:,} unmatched")
    n = duplicates("curated.category_recall_rate", ["branded_food_category", "nova_group"])
    check("curated.category_recall_rate (category, nova_group) unique", n == 0, f"{n:,} duplicates")
    n = duplicates("curated.allergen_recall", keys + ["allergen"])
    check("curated.allergen_recall (recall_number, event_id, gtin14, allergen) unique", n == 0,
          f"{n:,} duplicates")

    spark.stop()
    print(f"\n{len(failures)} check(s) failed" + (": " + "; ".join(failures) if failures else ""))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
