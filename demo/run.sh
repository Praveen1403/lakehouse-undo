#!/bin/sh
# Runs the named jobs, or all of them in order, one Spark process each.
set -e
[ $# -gt 0 ] || set -- $(PYTHONPATH=/demo:/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip) python3 -B -c 'import job; print(*job.JOBS)')
for name; do
  echo "== $name"
  /opt/spark/bin/spark-submit \
    --conf "spark.sql.catalog.lake.uri=${CATALOG_URI:-http://lakekeeper:8181/catalog}" \
    /demo/job.py "$name" >/tmp/job.log 2>&1 || { tail -60 /tmp/job.log; exit 1; }
done
