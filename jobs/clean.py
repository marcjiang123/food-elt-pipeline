"""Step 4: clean the latest raw extract of each dataset into Iceberg tables.

    spark-submit /home/iceberg/jobs/clean.py

clean.fdc_product      one row per FDC product record (branded_food + food on fdc_id)
clean.fda_recall       one row per FDA recall record
clean.fda_recall_upc   one row per barcode found in a recall's text (child table)
clean.off_product      one row per Open Food Facts product, nutriments flattened
clean.off_product_tag  one row per tag on an OFF product (child table)

Every column gets an explicit type. Text is trimmed and '' becomes NULL.
Join keys are normalized: barcodes to GTIN-14 (digits only, left-padded with
zeros to 14), company names to lowercase ASCII without punctuation or legal
suffixes. Duplicates are flagged, not removed.
"""

import json

import boto3
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BUCKET = "food-lake"

OFF_SCHEMA = """
    code STRING, product_name STRING, brands STRING, brand_owner STRING, quantity STRING,
    countries_tags ARRAY<STRING>, categories_tags ARRAY<STRING>, labels_tags ARRAY<STRING>,
    allergens_tags ARRAY<STRING>, additives_tags ARRAY<STRING>, ingredients_analysis_tags ARRAY<STRING>,
    ingredients_text STRING, nutriscore_grade STRING, nutriscore_score INT, nova_group INT,
    nutriments STRUCT<`energy-kcal_100g`: DOUBLE, fat_100g: DOUBLE, `saturated-fat_100g`: DOUBLE,
                      carbohydrates_100g: DOUBLE, sugars_100g: DOUBLE, fiber_100g: DOUBLE,
                      proteins_100g: DOUBLE, salt_100g: DOUBLE, sodium_100g: DOUBLE>,
    created_t BIGINT, last_modified_t BIGINT
"""
OFF_TAG_COLUMNS = ["categories_tags", "labels_tags", "allergens_tags", "additives_tags", "ingredients_analysis_tags"]

# Barcodes in recall text: digits after UPC/GTIN/EAN/barcode (spaces and dashes
# allowed), plus any bare run of 12-14 digits.
UPC_AFTER_KEYWORD = r"(?i)(?:UPC|GTIN|EAN|bar ?code)[^0-9]{0,25}([0-9][0-9 -]{6,22}[0-9])"
BARE_12_TO_14_DIGITS = r"(?<![0-9])([0-9]{12,14})(?![0-9])"
# GS1 restricted-circulation numbers (EAN-13 20-29, UPC-A number system 2,
# EAN-8 2xxxxxxx), as GTIN-14 prefixes. Retailers assign these internally, so
# the same number is a different product at a different store: not a usable
# join key. Dropping them costs 6 of 3,938 matched recalls.
RESTRICTED_CIRCULATION_PREFIXES = ("02", "002", "0000002")

s3 = boto3.client("s3")


# ------------------------------------------------------------------ helpers


def latest_manifest(dataset):
    """The manifest of the newest complete extract (a date folder with a _manifest.json)."""
    listing = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    for prefix in sorted((p["Prefix"] for p in listing.get("CommonPrefixes", [])), reverse=True):
        try:
            return json.loads(s3.get_object(Bucket=BUCKET, Key=f"{prefix}_manifest.json")["Body"].read())
        except s3.exceptions.NoSuchKey:
            continue
    raise RuntimeError(f"no complete raw extract for {dataset}")


def read_raw(spark, dataset, name):
    """Read one raw file and check its row count against the manifest."""
    manifest = latest_manifest(dataset)
    entry = next(f for f in manifest["files"] if f["file"].rsplit("/", 1)[1].split(".")[0] == name)
    path = f"s3a://{BUCKET}/{entry['file']}"
    if path.endswith(".jsonl.gz"):
        df = spark.read.schema(OFF_SCHEMA).json(path)
    else:
        # Postgres writes a quote inside a value as "" (doubled), not \".
        df = spark.read.option("header", True).option("escape", '"').csv(path)
    df = df.cache()
    rows = df.count()
    if rows != entry["rows"]:
        raise RuntimeError(f"{path}: read {rows} rows, manifest says {entry['rows']}")
    print(f"raw {dataset}/{name} ({manifest['date_loaded']}): {rows:,} rows, matches manifest")
    return df


def text(name):
    """Trimmed string; '' becomes NULL."""
    trimmed = F.trim(F.col(name))
    return F.when(trimmed != "", trimmed).alias(name)


def gtin14(column):
    """Barcode join key: digits only, left-padded with zeros to 14; NULL unless 8-14 digits."""
    digits = F.regexp_replace(column, "[^0-9]", "")
    return F.when(F.length(digits).between(8, 14), F.lpad(digits, 14, "0"))


def norm_name(name):
    """Company join key: lowercase, accents stripped, punctuation and legal suffixes removed."""
    s = F.translate(F.lower(F.col(name)), "àáâãäåçèéêëìíîïñòóôõöùúûüýÿ", "aaaaaaceeeeiiiinooooouuuuyy")
    s = F.regexp_replace(s, "[^a-z0-9]+", " ")
    s = F.regexp_replace(s, r"\b(inc|incorporated|llc|ltd|co|corp|corporation|company|the)\b", " ")
    s = F.trim(F.regexp_replace(s, " +", " "))
    return F.when(s != "", s)


def flag_duplicate_gtins(df, newest_first):
    """is_dup_gtin: True for every row of a GTIN except the newest one."""
    w = Window.partitionBy("gtin14").orderBy(*newest_first)
    return df.withColumn("is_dup_gtin", F.col("gtin14").isNotNull() & (F.row_number().over(w) > 1))


def write(df, table):
    df.writeTo(table).createOrReplace()
    print(f"{table}: {df.sparkSession.table(table).count():,} rows")


# ----------------------------------------------------------------- datasets


def clean_fdc(spark):
    branded = read_raw(spark, "fdc", "branded_food")
    food = read_raw(spark, "fdc", "food")
    # Dropped from food.csv: food_category_id (empty in every row) and
    # microbe_data (an all-null placeholder in all but 17 rows).
    joined = branded.join(food.select("fdc_id", "description", "data_type", "publication_date"), "fdc_id")
    product = joined.select(
        F.col("fdc_id").cast("int"),
        text("description"),
        text("brand_owner"),
        norm_name("brand_owner").alias("brand_owner_norm"),
        text("brand_name"),
        text("subbrand_name"),
        text("gtin_upc"),
        gtin14(F.col("gtin_upc")).alias("gtin14"),
        text("branded_food_category"),
        text("ingredients"),
        text("not_a_significant_source_of"),
        F.col("serving_size").cast("double"),
        text("serving_size_unit"),
        text("household_serving_fulltext"),
        text("package_weight"),
        text("data_type"),
        text("data_source"),
        text("market_country"),
        text("trade_channel"),
        text("preparation_state_code"),
        text("short_description"),
        text("material_code"),
        F.to_date("modified_date").alias("modified_date"),
        F.to_date("available_date").alias("available_date"),
        F.to_date("discontinued_date").alias("discontinued_date"),
        F.to_date("publication_date").alias("publication_date"),
    )
    product = flag_duplicate_gtins(product, [
        F.col("modified_date").desc_nulls_last(), F.col("available_date").desc_nulls_last(), F.col("fdc_id").desc()
    ])
    write(product, "clean.fdc_product")


def clean_fda(spark):
    raw = read_raw(spark, "fda", "food_enforcement")
    dates = ["recall_initiation_date", "center_classification_date", "report_date", "termination_date"]
    texts = [
        "recall_number", "classification", "status", "product_type", "voluntary_mandated",
        "initial_firm_notification", "recalling_firm", "address_1", "address_2", "city", "state",
        "postal_code", "country", "product_description", "product_quantity", "code_info",
        "more_code_info", "reason_for_recall", "distribution_pattern",
    ]
    # Dropped: openfda, an empty object ({}) in every record.
    recall = raw.select(
        *[text(c) for c in texts],
        F.col("event_id").cast("int"),
        norm_name("recalling_firm").alias("recalling_firm_norm"),
        *[F.to_date(c, "yyyyMMdd").alias(c) for c in dates],
    )
    recall = recall.withColumn("is_missing_recall_number", F.col("recall_number").isNull()).withColumn(
        "is_dup_recall_number",
        F.col("recall_number").isNotNull() & (F.count("*").over(Window.partitionBy("recall_number")) > 1),
    )
    write(recall, "clean.fda_recall")

    # Child table: one row per distinct barcode in a recall's text.
    recall_text = F.concat_ws(" ", "product_description", "code_info", "more_code_info")
    found = F.array_union(
        F.regexp_extract_all(recall_text, F.lit(UPC_AFTER_KEYWORD), 1),
        F.regexp_extract_all(recall_text, F.lit(BARE_12_TO_14_DIGITS), 1),
    )
    upc = (
        recall.select("recall_number", "event_id", F.explode(found).alias("code_text"))
        .withColumn("gtin14", gtin14(F.col("code_text")))
        .where(F.col("gtin14").isNotNull())
        .where(~F.col("gtin14").rlike("^(" + "|".join(RESTRICTED_CIRCULATION_PREFIXES) + ")"))
        .dropDuplicates(["recall_number", "event_id", "gtin14"])
        # GTIN check digit: weights 3,1,3,... over the first 13 digits.
        .withColumn("valid_check_digit", F.expr(
            "(10 - aggregate(sequence(1, 13), 0, (acc, i) -> "
            "acc + cast(substring(gtin14, i, 1) AS INT) * if(i % 2 = 1, 3, 1)) % 10) % 10"
            " = cast(substring(gtin14, 14, 1) AS INT)"
        ))
    )
    write(upc, "clean.fda_recall_upc")


def clean_off(spark):
    raw = read_raw(spark, "off", "products")
    product = raw.select(
        text("code"),
        gtin14(F.col("code")).alias("gtin14"),
        text("product_name"),
        text("brands"),
        text("brand_owner"),
        norm_name("brand_owner").alias("brand_owner_norm"),
        text("quantity"),
        text("ingredients_text"),
        # Grades a-e; OFF's "unknown" / "not-applicable" become NULL.
        F.when(F.lower("nutriscore_grade").isin("a", "b", "c", "d", "e"), F.lower("nutriscore_grade"))
        .alias("nutriscore_grade"),
        "nutriscore_score",
        "nova_group",
        F.col("nutriments.`energy-kcal_100g`").alias("energy_kcal_100g"),
        F.col("nutriments.fat_100g").alias("fat_100g"),
        F.col("nutriments.`saturated-fat_100g`").alias("saturated_fat_100g"),
        F.col("nutriments.carbohydrates_100g").alias("carbohydrates_100g"),
        F.col("nutriments.sugars_100g").alias("sugars_100g"),
        F.col("nutriments.fiber_100g").alias("fiber_100g"),
        F.col("nutriments.proteins_100g").alias("proteins_100g"),
        F.col("nutriments.salt_100g").alias("salt_100g"),
        F.col("nutriments.sodium_100g").alias("sodium_100g"),
        F.timestamp_seconds("created_t").alias("created_at"),
        F.timestamp_seconds("last_modified_t").alias("last_modified_at"),
    )
    product = flag_duplicate_gtins(product, [F.col("last_modified_at").desc(), F.col("code")])
    write(product, "clean.off_product")

    # Child table: one row per tag. countries_tags is left out: every product
    # has en:united-states, the subset's filter.
    tags = None
    for column in OFF_TAG_COLUMNS:
        part = raw.select(
            text("code"),
            gtin14(F.col("code")).alias("gtin14"),
            F.lit(column.removesuffix("_tags")).alias("tag_type"),
            F.explode(column).alias("tag"),
        )
        tags = part if tags is None else tags.unionByName(part)
    write(tags, "clean.off_product_tag")


def main():
    spark = (
        SparkSession.builder.appName("clean")
        .config("spark.sql.shuffle.partitions", "16")  # fewer, larger Parquet files
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE DATABASE IF NOT EXISTS clean LOCATION 's3://food-lake/clean'")
    clean_fdc(spark)
    clean_fda(spark)
    clean_off(spark)
    spark.stop()


if __name__ == "__main__":
    main()
