"""A bad load halfway down the pipeline, with lineage."""

from pyspark.sql import SparkSession

SparkSession.builder.appName("bad_day").getOrCreate().sql("INSERT INTO lake.demo.daily_sales VALUES (99, -5000)")
