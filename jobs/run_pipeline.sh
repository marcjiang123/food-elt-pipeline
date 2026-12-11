#!/bin/sh
# Runs the Spark steps of the pipeline in order; stops at the first failure.
# Started by the spark-iceberg container (docker-compose.yaml) once `ingest`
# (Steps 2-3) has finished.
set -e
cd /home/iceberg/jobs

echo "[pipeline] Step 4: clean"
spark-submit --driver-memory 4g clean.py

echo "[pipeline] Step 5: curate"
spark-submit --driver-memory 4g curate.py

echo "[pipeline] Step 6: validate"
spark-submit --driver-memory 4g validate.py

echo "[pipeline] Step 7: Athena saved queries"
python3 athena_queries.py

echo "[pipeline] done"
