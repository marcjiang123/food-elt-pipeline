"""Step 2: load the three datasets into their source systems, then exit.

- RDS for PostgreSQL instance `food-sources-db` (on Floci), database `sources`:
    fdc.food, fdc.branded_food   <- USDA FoodData Central CSVs
    fda.food_enforcement         <- openFDA food recall JSON
- MongoDB (`mongo` service), database `off`:
    products                     <- Open Food Facts US subset (JSON Lines)

Values are loaded as published, with no cleaning. The row/document count of
each object is the Step 2 baseline, written to
s3://food-lake/baseline/source_counts.json for the extract step to check.

Safe to rerun: every run empties the tables and drops the collection first,
so data is replaced, never duplicated.
"""

import gzip
import json
import time
from pathlib import Path

import boto3
import psycopg
import pymongo
from botocore.exceptions import ClientError

DATA = Path("/data")
FDC_DIR = DATA / "source/fdc/FoodData_Central_branded_food_csv_2026-10-29"
FDA_FILE = DATA / "source/fda_recalls/food-enforcement-0001-of-0001.json"
OFF_PARTS = sorted((DATA / "subset/off_us").glob("part-*.jsonl.gz"))

DB_INSTANCE = "food-sources-db"
DB_NAME = "sources"
USER, PASSWORD = "postgresuser", "postgrespw"
MONGO_URI = "mongodb://mongo:27017"
BUCKET = "food-lake"


def log(message):
    print(f"[load] {message}", flush=True)


def rds_endpoint():
    """Create the RDS instance if needed; return its endpoint once it is available."""
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=DB_INSTANCE, Engine="postgres", DBInstanceClass="db.t3.micro",
            AllocatedStorage=20, DBName=DB_NAME, MasterUsername=USER, MasterUserPassword=PASSWORD,
        )
        log(f"creating RDS instance {DB_INSTANCE}")
    except ClientError as e:
        if "AlreadyExists" not in e.response["Error"]["Code"]:
            raise
    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            return db["Endpoint"]
        time.sleep(2)


def connect_postgres(endpoint):
    """Postgres inside a new instance takes a few seconds to accept connections."""
    for _ in range(60):
        try:
            return psycopg.connect(host=endpoint["Address"], port=endpoint["Port"], dbname=DB_NAME,
                                   user=USER, password=PASSWORD)
        except psycopg.OperationalError:
            time.sleep(2)
    raise RuntimeError("Postgres did not accept connections")


def load_postgres(conn):
    """Replace the three tables' contents in one transaction; return their row counts."""
    with conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("schema.sql").read_text())
        cur.execute("TRUNCATE fdc.food, fdc.branded_food, fda.food_enforcement")

        # FDC: Postgres parses the CSV itself. food first: branded_food references it.
        for table, file in [("fdc.food", "food.csv"), ("fdc.branded_food", "branded_food.csv")]:
            with open(FDC_DIR / file, "rb") as f, cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv, HEADER)") as copy:
                while chunk := f.read(1 << 20):
                    copy.write(chunk)

        # FDA: one row per element of `results`; an absent key becomes NULL.
        cur.execute("SELECT * FROM fda.food_enforcement LIMIT 0")
        columns = [c.name for c in cur.description]
        records = json.loads(FDA_FILE.read_text(encoding="utf-8"))["results"]
        with cur.copy("COPY fda.food_enforcement FROM STDIN") as copy:
            for record in records:
                copy.write_row([json.dumps(record[c]) if c == "openfda" else record.get(c) for c in columns])

        counts = {}
        for table in ["fdc.food", "fdc.branded_food", "fda.food_enforcement"]:
            cur.execute(f"SELECT count(*) FROM {table}")
            counts[f"{DB_NAME}.{table}"] = cur.fetchone()[0]
    conn.commit()
    return counts


def load_mongo():
    """Drop and refill off.products from the JSON Lines parts; return the document count."""
    products = pymongo.MongoClient(MONGO_URI)["off"]["products"]
    products.drop()
    batch = []
    for part in OFF_PARTS:
        with gzip.open(part, "rt", encoding="utf-8") as f:
            for line in f:
                batch.append(json.loads(line))
                if len(batch) == 5_000:
                    products.insert_many(batch)
                    batch = []
    if batch:
        products.insert_many(batch)
    products.create_index("code")  # not unique: 3 barcodes appear twice
    return products.count_documents({})


def main():
    with connect_postgres(rds_endpoint()) as conn:
        log("loading Postgres: fdc.food, fdc.branded_food, fda.food_enforcement")
        pg_counts = load_postgres(conn)
    log("loading MongoDB: off.products")
    off_count = load_mongo()

    baseline = [
        {"dataset": obj.split(".")[1], "source_system": f"RDS PostgreSQL {DB_INSTANCE}", "object": obj, "count": n}
        for obj, n in pg_counts.items()
    ] + [{"dataset": "off", "source_system": "MongoDB", "object": "off.products", "count": off_count}]

    s3 = boto3.client("s3")
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
    s3.put_object(Bucket=BUCKET, Key="baseline/source_counts.json", Body=json.dumps({"objects": baseline}, indent=2))

    for entry in baseline:
        log(f"  {entry['source_system']:<32} {entry['object']:<30} {entry['count']:>12,}")
    log("done")


if __name__ == "__main__":
    main()
