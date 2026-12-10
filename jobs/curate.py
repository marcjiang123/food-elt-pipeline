"""Step 5: join the three clean datasets on gtin14 into curated Iceberg tables.

    spark-submit /home/iceberg/jobs/curate.py

curated.recall_product         one row per recalled barcode (one barcode in one
                               recall) that matched an FDC and/or OFF product
curated.category_recall_rate   one row per FDC category x NOVA group: products,
                               recalled products, recalls per 1,000 products (Q1)
curated.allergen_recall        one row per undeclared allergen in one recalled
                               product, with whether FDC / OFF label data list it (Q2)

Products are the current FDC record per GTIN and the non-duplicate OFF record
per GTIN. Also prints how many rows on each side fail to join, for the report.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Recall reason, by keyword in reason_for_recall; first match wins.
REASONS = [
    ("listeria", "listeria"),
    ("salmonella", "salmonella"),
    ("e_coli", r"e\.? ?coli|stec|o157"),
    ("botulism", "botulin|botulism"),
    ("allergen", "undeclared|allergen"),
    ("foreign_material", "foreign|metal|plastic|glass|rubber|wood"),
]

# Allergen -> (keywords in recall reason and FDC ingredients, OFF allergen tags)
ALLERGENS = [
    ("milk", r"\bmilk|dairy|whey|casein", ["en:milk"]),
    ("egg", r"\beggs?\b", ["en:eggs"]),
    ("peanut", "peanut", ["en:peanuts"]),
    ("tree_nuts", r"tree nut|almond|cashew|walnut|pecan|pistachio|hazelnut|macadamia|brazil nut|pine nut",
     ["en:nuts"]),
    ("soy", r"\bsoy", ["en:soybeans"]),
    ("wheat", r"wheat|gluten", ["en:gluten"]),
    ("fish", r"\bfish\b|anchov|\bcod\b|tuna|\bsalmon\b|pollock|tilapia", ["en:fish"]),
    ("shellfish", "shellfish|shrimp|crab|lobster|clam|oyster|mussel|scallop", ["en:crustaceans", "en:molluscs"]),
    ("sesame", "sesame", ["en:sesame-seeds"]),
]


def write(df, table):
    df.writeTo(table).createOrReplace()
    print(f"{table}: {df.sparkSession.table(table).count():,} rows")


def reason_category(column):
    text = F.lower(column)
    expr = F.lit("other")
    for name, pattern in reversed(REASONS):
        expr = F.when(text.rlike(pattern), name).otherwise(expr)
    return expr


def main():
    spark = (
        SparkSession.builder.appName("curate")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS curated LOCATION 's3://food-lake/curated'")

    fdc = spark.table("clean.fdc_product").where("NOT is_dup_gtin AND gtin14 IS NOT NULL").select(
        "gtin14", "fdc_id", F.col("description").alias("fdc_description"), "brand_owner",
        "branded_food_category", F.col("ingredients").alias("fdc_ingredients"),
    )
    off_allergens = (
        spark.table("clean.off_product_tag").where("tag_type = 'allergens' AND gtin14 IS NOT NULL")
        .groupBy("gtin14").agg(F.collect_set("tag").alias("off_allergen_tags"))
    )
    off = (
        spark.table("clean.off_product").where("NOT is_dup_gtin AND gtin14 IS NOT NULL")
        .select("gtin14", F.col("product_name").alias("off_product_name"), F.col("brands").alias("off_brands"),
                "nova_group", "nutriscore_grade", F.lit(True).alias("in_off"))
        .join(off_allergens, "gtin14", "left")
    )
    recalls = spark.table("clean.fda_recall")
    upc = spark.table("clean.fda_recall_upc")

    # ---- recall_product: recalled barcodes that match a catalog product
    r, u = recalls.alias("r"), upc.alias("u")
    recalled = u.join(
        r, F.col("u.recall_number").eqNullSafe(F.col("r.recall_number")) & (F.col("u.event_id") == F.col("r.event_id"))
    ).select(
        "r.recall_number", "r.event_id", "r.classification", "r.status", "r.recall_initiation_date",
        F.year("r.recall_initiation_date").alias("recall_year"),
        "r.recalling_firm", "r.product_description", "r.reason_for_recall",
        reason_category(F.col("r.reason_for_recall")).alias("reason_category"),
        "u.gtin14", "u.valid_check_digit",
    )
    recall_product = (
        recalled.join(fdc, "gtin14", "left").join(off, "gtin14", "left")
        .withColumn("in_fdc", F.col("fdc_id").isNotNull())
        .withColumn("in_off", F.coalesce("in_off", F.lit(False)))
    )
    matched = recall_product.where("in_fdc OR in_off").cache()
    write(matched.drop("off_allergen_tags"), "curated.recall_product")

    # ---- category_recall_rate (Q1): FDC products by category x NOVA group
    products = fdc.join(off.select("gtin14", "nova_group"), "gtin14", "left")
    recalled_fdc = (
        matched.where("in_fdc")
        .groupBy("gtin14").agg(
            F.countDistinct("recall_number").alias("n_recalls"),
            F.max(F.col("classification") == "Class I").alias("any_class_i"),
        )
    )
    category_rate = (
        products.join(recalled_fdc, "gtin14", "left")
        .groupBy("branded_food_category", "nova_group")
        .agg(
            F.count("*").alias("products"),
            F.count("n_recalls").alias("recalled_products"),
            F.count(F.when(F.col("any_class_i"), 1)).alias("class_i_recalled_products"),
            F.coalesce(F.sum("n_recalls"), F.lit(0)).alias("product_recalls"),
        )
        .withColumn("recalled_per_1000_products",
                    F.round(F.col("recalled_products") * 1000 / F.col("products"), 2))
    )
    write(category_rate, "curated.category_recall_rate")

    # ---- allergen_recall (Q2): one row per undeclared allergen per recalled product
    allergens = spark.createDataFrame(
        [(name, pattern, tags) for name, pattern, tags in ALLERGENS],
        "allergen STRING, pattern STRING, off_tags ARRAY<STRING>",
    )
    allergen_recall = (
        matched.where("reason_category = 'allergen'")
        .join(allergens, F.expr("lower(reason_for_recall) RLIKE pattern"))
        .select(
            "recall_number", "event_id", "classification", "recall_initiation_date", "recall_year",
            "recalling_firm", "reason_for_recall", "gtin14", "fdc_id", "fdc_description", "brand_owner",
            "branded_food_category", "off_product_name", "allergen",
            # NULL when that catalog has no record (or no ingredient list) for the product.
            F.when(F.col("fdc_ingredients").isNotNull(), F.expr("lower(fdc_ingredients) RLIKE pattern"))
            .alias("in_fdc_ingredients"),
            F.when(F.col("in_off"),
                   F.arrays_overlap(F.coalesce("off_allergen_tags", F.array().cast("array<string>")), "off_tags"))
            .alias("in_off_allergen_tags"),
        )
    )
    write(allergen_recall, "curated.allergen_recall")

    # ---- join coverage, for the report. A recall is identified by
    # recall_number + event_id; one record has no recall_number, so use a
    # NULL-safe string key.
    def recall_key(df):
        return df.select(F.concat_ws("|", F.coalesce("recall_number", F.lit("")), "event_id").alias("k")).distinct()

    def n(df):
        return df.count()

    all_recalls = recall_key(recalls)
    with_code = recall_key(upc)
    matched_any = recall_key(matched)
    print("\njoin coverage")
    print(f"  recalls:                         {n(all_recalls):,}")
    print(f"    no barcode in text:            {n(all_recalls.join(with_code, 'k', 'left_anti')):,}")
    print(f"    barcode(s), no catalog match:  {n(with_code.join(matched_any, 'k', 'left_anti')):,}")
    print(f"    matched FDC or OFF:            {n(matched_any):,}")
    print(f"      matched FDC:                 {n(recall_key(matched.where('in_fdc'))):,}")
    print(f"      matched OFF:                 {n(recall_key(matched.where('in_off'))):,}")
    unmatched_codes = upc.join(matched.select("gtin14").distinct(), "gtin14", "left_anti")
    print(f"  recall barcodes with no match:   {n(unmatched_codes):,} "
          f"({n(unmatched_codes.where('NOT valid_check_digit')):,} fail the GTIN check digit: likely lot numbers)")
    fdc_g, off_g = fdc.select("gtin14"), off.select("gtin14")
    print(f"  FDC current GTINs: {n(fdc_g):,}; not in OFF: {n(fdc_g.join(off_g, 'gtin14', 'left_anti')):,}")
    print(f"  OFF GTINs:         {n(off_g):,}; not in FDC: {n(off_g.join(fdc_g, 'gtin14', 'left_anti')):,}")

    spark.stop()


if __name__ == "__main__":
    main()
