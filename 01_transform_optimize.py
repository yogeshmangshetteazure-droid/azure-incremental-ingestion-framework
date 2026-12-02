# Databricks notebook source
# 01 - Transform incremental data and optimize Delta tables
# NOTE: Replace paths and table names with your own.

from pyspark.sql import functions as F

STORAGE = "<your-storage-account>"
RAW = f"abfss://raw@{STORAGE}.dfs.core.windows.net"
CURATED = f"abfss://curated@{STORAGE}.dfs.core.windows.net"

# COMMAND ----------
orders = spark.read.parquet(f"{RAW}/orders/")
customers = spark.read.parquet(f"{RAW}/customers/")  # small table

# Broadcast join: avoids shuffling the large table
enriched = (orders
            .join(F.broadcast(customers), "customer_id", "left")
            .withColumn("order_date", F.to_date("order_ts")))

# COMMAND ----------
# Partition by date for efficient pruning
(enriched.write
 .format("delta")
 .mode("append")
 .partitionBy("order_date")
 .save(f"{CURATED}/orders_enriched/"))

# COMMAND ----------
# Compact small files and co-locate data for faster queries
spark.sql(f"OPTIMIZE delta.`{CURATED}/orders_enriched/` ZORDER BY (customer_id)")
