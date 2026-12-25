"""Print every row of every demo table. Run without the lineage listener, so that it leaves no trace."""

import json

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("dump").getOrCreate()
for (name,) in sorted((t.tableName,) for t in spark.sql("SHOW TABLES IN lake.demo").collect()):
    rows = sorted(json.dumps(r.asDict(), sort_keys=True) for r in spark.table(f"lake.demo.{name}").collect())
    print("DUMP", json.dumps([name, rows]))
