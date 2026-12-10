"""Step 2: load the three datasets into their source systems, then exit.

- RDS for PostgreSQL instance `food-sources-db` (on Floci), database `sources`:
    fdc.food, fdc.branded_food   <- USDA FoodData Central CSVs
    fda.food_enforcement         <- openFDA food recall JSON
- MongoDB (`mongo` service), database `off`:
    products                     <- Open Food Facts US subset (JSON Lines)

Values are loaded as published, with no cleaning. Every load counts the
records it read from the file and checks the count the source system reports
against it, then writes the Step 2 baseline to
s3://food-lake/baseline/source_counts.json for the extract step to check
against.

Safe to rerun: a table or collection already loaded from the same file
(matching byte size and row count in the audit record) is skipped. Anything
else is reloaded from scratch: Postgres loads replace rows in one transaction,
and MongoDB drops and refills the collection.
"""

import csv
import gzip
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
import pymongo
from botocore.exceptions import ClientError

DATA = Path(os.environ.get("DATA_DIR", "/data"))
FDC_DIR = DATA / "source/fdc/FoodData_Central_branded_food_csv_2026-10-29"
FDA_FILE = DATA / "source/fda_recalls/food-enforcement-0001-of-0001.json"
OFF_DIR = DATA / "subset/off_us"
OFF_PARTS = "part-*.jsonl.gz"

DB_INSTANCE = "food-sources-db"
DB_NAME = "sources"
MASTER_USER = "postgresuser"
MASTER_PASSWORD = "postgrespw"

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = "off"
MONGO_COLLECTION = "products"
MONGO_BATCH = 5_000

LAKE_BUCKET = "food-lake"
BASELINE_KEY = "baseline/source_counts.json"

# Loaded in this order: branded_food references food.
FDC_TABLES = [("fdc.food", "food.csv"), ("fdc.branded_food", "branded_food.csv")]
FDA_TABLE = "fda.food_enforcement"

csv.field_size_limit(sys.maxsize)  # ingredient lists run to several KB


def log(message):
    print(f"[source-loader] {message}", flush=True)


def check_inputs():
    """Fail early, naming every missing file, instead of halfway through a load."""
    off_parts = sorted(OFF_DIR.glob(OFF_PARTS))
    expected = [FDC_DIR / name for _, name in FDC_TABLES] + [FDA_FILE, OFF_DIR / "_subset_stats.json"]
    missing = [str(p) for p in expected if not p.is_file()]
    if not off_parts:
        missing.append(str(OFF_DIR / OFF_PARTS))
    if missing:
        log("missing input files (paths inside the container; ./data on the host is mounted at /data):")
        for path in missing:
            log(f"  {path}")
        log("report.md (Step 1 table) lists where each dataset comes from")
        sys.exit(1)
    return off_parts


# ---------------------------------------------------------------- Postgres


def ensure_rds_instance():
    """Create the RDS instance if needed and return its endpoint once it is available."""
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=DB_INSTANCE,
            Engine="postgres",
            DBInstanceClass="db.t3.micro",
            AllocatedStorage=20,
            DBName=DB_NAME,
            MasterUsername=MASTER_USER,
            MasterUserPassword=MASTER_PASSWORD,
        )
        log(f"creating RDS instance {DB_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {DB_INSTANCE} exists")

    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            endpoint = db["Endpoint"]
            log(f"RDS instance available at {endpoint['Address']}:{endpoint['Port']}")
            return endpoint
        time.sleep(2)


def connect_postgres(endpoint):
    """Connect as the master user, waiting for Postgres inside the instance to accept connections."""
    deadline = time.monotonic() + 120
    while True:
        try:
            return psycopg.connect(
                host=endpoint["Address"],
                port=endpoint["Port"],
                dbname=DB_NAME,
                user=MASTER_USER,
                password=MASTER_PASSWORD,
                autocommit=True,
            )
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def table_columns(cur, table):
    schema, name = table.split(".")
    cur.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, name),
    )
    return [r[0] for r in cur.fetchall()]


def already_loaded(cur, table, source_file):
    """True if the audit says `table` came from this exact file and its row count still matches."""
    cur.execute("SELECT file_bytes, row_count FROM public.load_audit WHERE table_name = %s", (table,))
    audit = cur.fetchone()
    if audit is None or audit[0] != source_file.stat().st_size:
        return False
    cur.execute(f"SELECT count(*) FROM {table}")
    return cur.fetchone()[0] == audit[1]


def load_postgres_table(conn, table, source_file, columns, rows):
    """Replace `table` with `rows` in one transaction; return (records read, rows in table)."""
    started = time.monotonic()
    with conn.transaction(), conn.cursor() as cur:
        # CASCADE: truncating fdc.food also empties fdc.branded_food, whose
        # audit then no longer matches, so it is reloaded next.
        cur.execute(f"TRUNCATE {table} CASCADE")
        read = 0
        with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
                read += 1
        cur.execute(f"SELECT count(*) FROM {table}")
        loaded = cur.fetchone()[0]
        if loaded != read:
            raise RuntimeError(f"{table}: read {read} records from {source_file} but the table holds {loaded}")
        cur.execute(
            "INSERT INTO public.load_audit (table_name, source_file, file_bytes, row_count)"
            " VALUES (%s, %s, %s, %s)"
            " ON CONFLICT (table_name) DO UPDATE SET source_file = EXCLUDED.source_file,"
            " file_bytes = EXCLUDED.file_bytes, row_count = EXCLUDED.row_count, loaded_at = now()",
            (table, str(source_file), source_file.stat().st_size, loaded),
        )
    log(f"loaded {loaded:,} rows into {table} in {time.monotonic() - started:.0f}s")
    return read, loaded


def csv_rows(path, columns):
    """Yield CSV records as lists of strings, after checking the header matches the table."""
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        if header != columns:
            raise RuntimeError(f"{path}: header {header} does not match table columns {columns}")
        yield from reader


def fda_rows(results, columns):
    """Yield one row per recall record. An absent key becomes NULL; `openfda` is stored as JSON text."""
    for record in results:
        unexpected = set(record) - set(columns)
        if unexpected:
            raise RuntimeError(f"{FDA_FILE}: unexpected fields {sorted(unexpected)}")
        row = []
        for column in columns:
            value = record.get(column)
            if isinstance(value, (dict, list)):
                value = json.dumps(value)
            row.append(value)
        yield row


def load_postgres(baseline):
    endpoint = ensure_rds_instance()
    with connect_postgres(endpoint) as conn:
        with conn.cursor() as cur:
            cur.execute(Path(__file__).with_name("schema.sql").read_text())

        sources = [(table, FDC_DIR / name) for table, name in FDC_TABLES] + [(FDA_TABLE, FDA_FILE)]
        for table, source_file in sources:
            with conn.cursor() as cur:
                columns = table_columns(cur, table)
                skip = already_loaded(cur, table, source_file)
            if skip:
                log(f"{table} already loaded from {source_file.name}")
            elif table == FDA_TABLE:
                doc = json.loads(source_file.read_text(encoding="utf-8"))
                results = doc["results"]
                total = doc["meta"]["results"]["total"]
                if len(results) != total:
                    raise RuntimeError(f"{source_file}: meta says {total} records, file holds {len(results)}")
                load_postgres_table(conn, table, source_file, columns, fda_rows(results, columns))
            else:
                load_postgres_table(conn, table, source_file, columns, csv_rows(source_file, columns))

            with conn.cursor() as cur:
                cur.execute("SELECT row_count, loaded_at FROM public.load_audit WHERE table_name = %s", (table,))
                rows, loaded_at = cur.fetchone()
            baseline.append({
                "dataset": "fdc" if table.startswith("fdc.") else "fda",
                "source_system": f"RDS PostgreSQL {DB_INSTANCE}",
                "object": f"{DB_NAME}.{table}",
                "source_files": [str(source_file.relative_to(DATA))],
                "count": rows,
                "loaded_at": loaded_at.isoformat(),
            })


# ----------------------------------------------------------------- MongoDB


def connect_mongo():
    client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=120_000)
    client.admin.command("ping")
    return client


def load_mongo(baseline, parts):
    client = connect_mongo()
    db = client[MONGO_DB]
    products = db[MONGO_COLLECTION]
    audit = db["_load_audit"]
    files = [{"name": p.name, "bytes": p.stat().st_size} for p in parts]

    record = audit.find_one({"_id": MONGO_COLLECTION})
    if record and record["files"] == files and products.estimated_document_count() == record["count"]:
        log(f"{MONGO_DB}.{MONGO_COLLECTION} already loaded from {len(parts)} part files")
    else:
        started = time.monotonic()
        products.drop()
        read = 0
        batch = []
        for part in parts:
            with gzip.open(part, "rt", encoding="utf-8") as f:
                for line in f:
                    batch.append(json.loads(line))
                    if len(batch) == MONGO_BATCH:
                        products.insert_many(batch, ordered=False)
                        read += len(batch)
                        batch = []
            log(f"  {part.name}: {read:,} documents so far")
        if batch:
            products.insert_many(batch, ordered=False)
            read += len(batch)

        loaded = products.count_documents({})
        if loaded != read:
            raise RuntimeError(f"{MONGO_DB}.{MONGO_COLLECTION}: read {read} lines but the collection holds {loaded}")
        stats = json.loads((OFF_DIR / "_subset_stats.json").read_text())
        if loaded != stats["records_kept"]:
            raise RuntimeError(f"loaded {loaded} documents; _subset_stats.json says {stats['records_kept']}")
        # Not unique: 3 barcodes appear twice in the subset (a Step 4 finding).
        products.create_index("code")
        record = {
            "_id": MONGO_COLLECTION,
            "files": files,
            "count": loaded,
            "loaded_at": datetime.now(timezone.utc),
        }
        audit.replace_one({"_id": MONGO_COLLECTION}, record, upsert=True)
        log(f"loaded {loaded:,} documents into {MONGO_DB}.{MONGO_COLLECTION} in {time.monotonic() - started:.0f}s")

    loaded_at = record["loaded_at"]
    if loaded_at.tzinfo is None:  # pymongo returns naive UTC datetimes
        loaded_at = loaded_at.replace(tzinfo=timezone.utc)
    baseline.append({
        "dataset": "off",
        "source_system": "MongoDB",
        "object": f"{MONGO_DB}.{MONGO_COLLECTION}",
        "source_files": [str(p.relative_to(DATA)) for p in parts],
        "count": record["count"],
        "loaded_at": loaded_at.isoformat(),
    })
    client.close()


# ---------------------------------------------------------------- baseline


def write_baseline(baseline):
    s3 = boto3.client("s3")
    try:
        s3.head_bucket(Bucket=LAKE_BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=LAKE_BUCKET)
        log(f"created s3://{LAKE_BUCKET}")
    body = {"written_at": datetime.now(timezone.utc).isoformat(), "objects": baseline}
    s3.put_object(Bucket=LAKE_BUCKET, Key=BASELINE_KEY, Body=json.dumps(body, indent=2).encode())
    log(f"baseline written to s3://{LAKE_BUCKET}/{BASELINE_KEY}")
    for entry in baseline:
        log(f"  {entry['source_system']:<38} {entry['object']:<30} {entry['count']:>12,}")


def main():
    parts = check_inputs()
    baseline = []
    load_postgres(baseline)
    load_mongo(baseline, parts)
    write_baseline(baseline)
    log("done")


if __name__ == "__main__":
    main()
