"""Step 3: copy every source object, untransformed, into the raw (bronze) layer.

    s3://food-lake/raw/<dataset>/<date_loaded>/<object>.<csv|jsonl>.gz
    s3://food-lake/raw/<dataset>/<date_loaded>/_manifest.json

Postgres tables are written by Postgres itself (COPY ... CSV HEADER), which
keeps NULL (an unquoted empty field) distinct from '' (a quoted ""). MongoDB
documents are written one JSON object per line, without the `_id` MongoDB adds
on insert. Each object's row count must equal the Step 2 baseline, or the run
fails. A same-day rerun deletes that day's folder first, so it never
duplicates data.
"""

import gzip
import json
import tempfile
from datetime import datetime, timezone

import boto3
import psycopg
import pymongo

BUCKET = "food-lake"
BASELINE_KEY = "baseline/source_counts.json"
MONGO_URI = "mongodb://mongo:27017"

# dataset -> (source system, source objects)
DATASETS = {
    "fdc": ("RDS PostgreSQL food-sources-db", ["fdc.food", "fdc.branded_food"]),
    "fda": ("RDS PostgreSQL food-sources-db", ["fda.food_enforcement"]),
    "off": ("MongoDB", ["off.products"]),
}

s3 = boto3.client("s3")


def log(message):
    print(f"[extract] {message}", flush=True)


def connect_postgres():
    rds = boto3.client("rds")
    endpoint = rds.describe_db_instances(DBInstanceIdentifier="food-sources-db")["DBInstances"][0]["Endpoint"]
    return psycopg.connect(host=endpoint["Address"], port=endpoint["Port"], dbname="sources",
                           user="etluser", password="etlpassword", autocommit=True)


def extract_table(pg, table, path):
    """Write one Postgres table to a gzipped CSV file; return the row count."""
    with pg.cursor() as cur, gzip.open(path, "wb") as out:
        with cur.copy(f"COPY (SELECT * FROM {table}) TO STDOUT WITH (FORMAT csv, HEADER)") as copy:
            for chunk in copy:
                out.write(chunk)
        return cur.rowcount


def extract_collection(collection, path):
    """Write one MongoDB collection to a gzipped JSON Lines file; return the document count."""
    rows = 0
    with gzip.open(path, "wt", encoding="utf-8") as out:
        for doc in collection.find({}, {"_id": 0}):
            out.write(json.dumps(doc, ensure_ascii=False) + "\n")
            rows += 1
    return rows


def delete_prefix(prefix):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})
            log(f"  deleted {len(keys)} files from an earlier run today")


def main():
    date_loaded = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    baseline = json.loads(s3.get_object(Bucket=BUCKET, Key=BASELINE_KEY)["Body"].read())
    expected = {entry["object"]: entry["count"] for entry in baseline["objects"]}

    pg = connect_postgres()
    mongo = pymongo.MongoClient(MONGO_URI)

    for dataset, (source_system, objects) in DATASETS.items():
        prefix = f"raw/{dataset}/{date_loaded}/"
        log(f"{dataset} -> s3://{BUCKET}/{prefix}")
        delete_prefix(prefix)

        files = []
        for obj in objects:
            name = obj.split(".")[1]
            with tempfile.NamedTemporaryFile() as tmp:
                if source_system == "MongoDB":
                    db, coll = obj.split(".")
                    rows = extract_collection(mongo[db][coll], tmp.name)
                    key, source_object = f"{prefix}{name}.jsonl.gz", obj
                else:
                    rows = extract_table(pg, obj, tmp.name)
                    key, source_object = f"{prefix}{name}.csv.gz", f"sources.{obj}"
                s3.upload_file(tmp.name, BUCKET, key)

            if rows != expected[source_object]:
                raise RuntimeError(f"{source_object}: extracted {rows} rows, baseline is {expected[source_object]}")
            log(f"  {source_object}: {rows:,} rows -> {key} (matches baseline)")
            files.append({"file": key, "source_object": source_object, "rows": rows})

        manifest = {
            "dataset": dataset,
            "date_loaded": date_loaded,
            "source_system": source_system,
            "extracted_at": datetime.now(timezone.utc).isoformat(),
            "files": files,
        }
        s3.put_object(Bucket=BUCKET, Key=f"{prefix}_manifest.json", Body=json.dumps(manifest, indent=2))

    log("done")


if __name__ == "__main__":
    main()
