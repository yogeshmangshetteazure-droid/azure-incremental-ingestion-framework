# Databricks notebook source
# 02 - Data quality checks: row-count reconciliation, null thresholds, schema drift
# Results are written to the audit_log table in Azure SQL Database.
# NOTE: Replace placeholders. Get the JDBC password from a Key Vault-backed secret scope.

from pyspark.sql import functions as F
from datetime import datetime

STORAGE = "<your-storage-account>"
CURATED = f"abfss://curated@{STORAGE}.dfs.core.windows.net"
TABLE = "orders_enriched"

df = spark.read.format("delta").load(f"{CURATED}/{TABLE}/")
results = []

def record(check, status, details):
    results.append((TABLE, check, status, details, datetime.utcnow()))

# COMMAND ----------
# 1) Row-count reconciliation (pass in the source count from ADF as a notebook parameter)
dbutils.widgets.text("source_rows", "0")
source_rows = int(dbutils.widgets.get("source_rows"))
target_rows = df.count()
record("row_count_reconciliation",
       "PASS" if source_rows == target_rows else "FAIL",
       f"source={source_rows}, target={target_rows}")

# COMMAND ----------
# 2) Null threshold check (fail if a key column has more than 1% nulls)
THRESHOLD = 0.01
for col in ["order_id", "customer_id"]:
    null_ratio = df.filter(F.col(col).isNull()).count() / max(target_rows, 1)
    record(f"null_check_{col}",
           "PASS" if null_ratio <= THRESHOLD else "FAIL",
           f"null_ratio={null_ratio:.4f}")

# COMMAND ----------
# 3) Schema drift check against the expected columns
expected = {"order_id", "customer_id", "order_ts", "order_date"}
missing = expected - set(df.columns)
record("schema_drift",
       "PASS" if not missing else "FAIL",
       f"missing_columns={sorted(missing)}")

# COMMAND ----------
audit_df = spark.createDataFrame(
    results, ["table_name", "check_name", "check_status", "details", "run_ts"])
display(audit_df)

# Write to Azure SQL audit_log (uncomment and configure):
# (audit_df.write.format("jdbc")
#  .option("url", "jdbc:sqlserver://<server>.database.windows.net:1433;database=<db>")
#  .option("dbtable", "dbo.audit_log")
#  .option("user", dbutils.secrets.get("kv-scope", "sql-user"))
#  .option("password", dbutils.secrets.get("kv-scope", "sql-password"))
#  .mode("append").save())
