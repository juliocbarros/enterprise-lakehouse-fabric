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

# CELL ********************

import re
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

LINEAGE_COLUMNS = ["_ingested_at", "_source_table", "_pipeline_run_id"]

_PEOPLE = {"drop": ["HashedPassword", "Photo"],
           "hash": ["LogonName", "EmailAddress", "PhoneNumber", "FaxNumber"]}
_SUPPLIERS = {"hash": ["PhoneNumber", "FaxNumber", "BankAccountName", "BankAccountBranch",
                       "BankAccountCode", "BankAccountNumber", "BankInternationalCode"]}
_CUSTOMERS = {"hash": ["PhoneNumber", "FaxNumber"]}

PII_RULES = {
    "application.people": _PEOPLE,
    "application.people_archive": _PEOPLE,
    "purchasing.suppliers": _SUPPLIERS,
    "purchasing.suppliers_archive": _SUPPLIERS,
    "sales.customers": _CUSTOMERS,
    "sales.customers_archive": _CUSTOMERS,
}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def to_snake_case(name: str) -> str:
    """StockItemID -> stock_item_id, IsoAlpha3Code -> iso_alpha3_code."""
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name)
    return re.sub(r"_+", "_", s).lower()


def silver_table_name(schema: str, table: str) -> str:
    """('Sales', 'InvoiceLines') -> 'sales.invoice_lines'."""
    return f"{schema.lower()}.{to_snake_case(table)}"


def primary_keys(table: str, data_columns: list) -> list:
    """WWI convention: the first column is the key; archives also need ValidFrom."""
    keys = [data_columns[0]]
    if table.endswith("_Archive"):
        keys.append("ValidFrom")
    return keys

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def deduplicate(df: DataFrame, keys: list) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def apply_pii_rules(df: DataFrame, rules: dict) -> DataFrame:
    df = df.drop(*[c for c in rules.get("drop", []) if c in df.columns])
    for c in rules.get("hash", []):
        if c in df.columns:
            df = df.withColumn(c, F.sha2(F.col(c).cast("string"), 256))
    return df


def clean_strings(df: DataFrame) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            trimmed = F.trim(F.col(field.name))
            df = df.withColumn(field.name, F.when(trimmed == "", None).otherwise(trimmed))
    return df


def rename_to_snake(df: DataFrame) -> DataFrame:
    return df.select([F.col(c).alias(to_snake_case(c)) for c in df.columns])


def transform_bronze_table(df: DataFrame, schema: str, table: str) -> DataFrame:
    """Full Bronze -> Silver rule set for one table."""
    data_columns = [c for c in df.columns if c not in LINEAGE_COLUMNS]
    df = deduplicate(df, primary_keys(table, data_columns))
    df = apply_pii_rules(df, PII_RULES.get(f"{schema.lower()}.{table.lower()}", {}))
    df = clean_strings(df)
    df = rename_to_snake(df)
    return df.withColumn("_silver_loaded_at", F.current_timestamp())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
