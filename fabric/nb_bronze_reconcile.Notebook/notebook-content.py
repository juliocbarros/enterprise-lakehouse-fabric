# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e0607a01-e962-4ce1-aa1c-8c23585093ee",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "f599bd9c-85be-4dc1-9b3c-53725fc89686",
# META       "known_lakehouses": [
# META         {
# META           "id": "e0607a01-e962-4ce1-aa1c-8c23585093ee"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

tables_json = "[]"
run_id = "manual"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from datetime import datetime, timezone
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

schema = StructType([
    StructField("run_id", StringType()),
    StructField("checked_at", TimestampType()),
    StructField("table_name", StringType()),
    StructField("source_rows", LongType()),
    StructField("bronze_rows", LongType()),
    StructField("status", StringType()),
])

checked_at = datetime.now(timezone.utc)
rows = []
for t in json.loads(tables_json):
    table = f"{t['schema_name'].lower()}.{t['table_name']}"
    expected = int(t["source_rows"])
    try:
        actual = spark.table(table).count()
        status = "PASS" if actual == expected else "FAIL"
    except Exception:
        actual, status = None, "MISSING"
    rows.append((run_id, checked_at, table, expected, actual, status))

result = spark.createDataFrame(rows, schema)
if not rows:
    raise Exception("No tables received in tables_json: check the pipeline parameters")
spark.sql("CREATE SCHEMA IF NOT EXISTS audit")
result.write.mode("append").saveAsTable("audit.bronze_reconciliation")

display(result.orderBy("status", "table_name"))

failed = result.filter("status <> 'PASS'").count()
if failed:
    raise Exception(f"Bronze reconciliation failed for {failed} table(s)")
print(f"OK: {result.count()} tables reconciled")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
