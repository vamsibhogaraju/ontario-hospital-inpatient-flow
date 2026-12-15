# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "64e98cb7-7ef4-45c1-b159-dc4c7c2dc7e5",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "126921aa-34d9-4e7f-ab3a-daca96be1870",
# META       "known_lakehouses": [
# META         {
# META           "id": "64e98cb7-7ef4-45c1-b159-dc4c7c2dc7e5"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_load: DAD bronze layer
# 
# This notebook loads the 13 synthetic DAD CSV files from the landing folder into **Delta tables in the bronze layer** (`lh_bronze`, schema `dbo`).
# 
# **What bronze means here:** the data is stored exactly as it arrived. Every column is kept as text. There is no cleaning, trimming, de-duplication or type casting. Those happen in silver. Keeping the raw text means the planted data quality errors are still there for silver to find.
# 
# **Before you run it**
# - Attach `lh_bronze` as the notebook's **default lakehouse**, so relative paths like `Files/...` work.
# - The 13 CSVs must be in `Files/landing/dad/<batch_id>/`.
# 
# **Steps**
# 1. Parameters: where the files are and which batch this is.
# 2. Setup: imports and the load timestamp.
# 3. Schemas: the exact columns for each table.
# 4. Load helper: read, check the header, add ingest columns, write.
# 5. Load all 13 tables.
# 6. Row count check: expected vs CSV vs Delta.

# MARKDOWN ********************

# ## 1. Parameters
# 
# `landing_root` is the landing folder for the DAD files, and `batch_id` is the date folder inside it. Together they give the source folder `Files/landing/dad/2026-12-06`.
# 
# This is the notebook's **parameters cell** (tagged `parameters`), so a pipeline can pass a different `batch_id` later.

# PARAMETERS CELL ********************

landing_root = "Files/landing/dad"   # landing folder in lh_bronze (relative to the default lakehouse)
batch_id = "2026-12-06"              # date folder of this batch; also written to every row as _batch_id

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Setup
# 
# Imports, the full source folder, and one load timestamp for the whole run. Every table loaded in this run gets the same `_ingest_ts`, so you can tell which rows came in together.

# CELL ********************

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

source_folder = f"{landing_root}/{batch_id}"
ingest_ts = datetime.now(timezone.utc)   # one timestamp for the whole run (UTC)

print(f"Source folder: {source_folder}")
print(f"Batch id:      {batch_id}")
print(f"Ingest time:   {ingest_ts.isoformat()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Schemas
# 
# One explicit schema per table, with the column names in the same order as the CSV header. Every column is `StringType`.
# 
# There is **no `inferSchema`**: Spark would guess types and quietly turn bad values (like a text code in a number column) into nulls, which would hide the errors silver needs to find.

# CELL ********************

# One explicit schema per table. Every column is a string: bronze keeps the raw text exactly as it
# arrived, so the planted data quality errors survive to silver. Column order = CSV header order.
BRONZE_SCHEMAS = {
    "fact_discharge": StructType([
        StructField("abstract_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("institution_id", StringType(), True),
        StructField("admit_datetime", StringType(), True),
        StructField("admit_category", StringType(), True),
        StructField("entry_code", StringType(), True),
        StructField("admit_via_ambulance", StringType(), True),
        StructField("ed_decision_to_admit_datetime", StringType(), True),
        StructField("left_ed_datetime", StringType(), True),
        StructField("discharge_datetime", StringType(), True),
        StructField("discharge_disposition", StringType(), True),
        StructField("mrp_service_id", StringType(), True),
        StructField("mrdx_code", StringType(), True),
        StructField("cmg_code", StringType(), True),
        StructField("comorbidity_level", StringType(), True),
        StructField("riw", StringType(), True),
        StructField("elos_days", StringType(), True),
        StructField("total_los_days", StringType(), True),
        StructField("acute_los_days", StringType(), True),
        StructField("alc_los_days", StringType(), True),
        StructField("scu_hours", StringType(), True),
        StructField("age_at_admission", StringType(), True),
    ]),
    "fact_diagnosis": StructType([
        StructField("abstract_id", StringType(), True),
        StructField("diag_seq_num", StringType(), True),
        StructField("diagnosis_code", StringType(), True),
        StructField("diagnosis_type", StringType(), True),
    ]),
    "fact_intervention": StructType([
        StructField("abstract_id", StringType(), True),
        StructField("interv_seq_num", StringType(), True),
        StructField("cci_code", StringType(), True),
        StructField("intervention_date", StringType(), True),
        StructField("intervention_location", StringType(), True),
    ]),
    "fact_scu": StructType([
        StructField("abstract_id", StringType(), True),
        StructField("scu_seq_num", StringType(), True),
        StructField("scu_unit_type", StringType(), True),
        StructField("scu_admit_datetime", StringType(), True),
        StructField("scu_discharge_datetime", StringType(), True),
    ]),
    "fact_service_transfer": StructType([
        StructField("abstract_id", StringType(), True),
        StructField("transfer_seq_num", StringType(), True),
        StructField("service_id", StringType(), True),
        StructField("transfer_datetime", StringType(), True),
    ]),
    "dim_patient": StructType([
        StructField("patient_id", StringType(), True),
        StructField("hcn_hash", StringType(), True),
        StructField("sex", StringType(), True),
        StructField("birth_date", StringType(), True),
        StructField("postal_fsa", StringType(), True),
        StructField("income_quintile", StringType(), True),
    ]),
    "dim_institution": StructType([
        StructField("institution_id", StringType(), True),
        StructField("institution_code", StringType(), True),
        StructField("institution_name", StringType(), True),
        StructField("network_name", StringType(), True),
        StructField("setting", StringType(), True),
        StructField("oh_region", StringType(), True),
        StructField("peer_group", StringType(), True),
        StructField("staffed_beds", StringType(), True),
    ]),
    "dim_date": StructType([
        StructField("date_key", StringType(), True),
        StructField("date", StringType(), True),
        StructField("calendar_year", StringType(), True),
        StructField("month_num", StringType(), True),
        StructField("month_name", StringType(), True),
        StructField("fiscal_year", StringType(), True),
        StructField("fiscal_period", StringType(), True),
        StructField("fiscal_quarter", StringType(), True),
        StructField("weekday_name", StringType(), True),
        StructField("is_weekend", StringType(), True),
        StructField("is_stat_holiday", StringType(), True),
    ]),
    "dim_cmg": StructType([
        StructField("cmg_code", StringType(), True),
        StructField("cmg_description", StringType(), True),
        StructField("case_group", StringType(), True),
        StructField("typical_elos_days", StringType(), True),
        StructField("typical_riw", StringType(), True),
        StructField("hig_readmission_selected", StringType(), True),
    ]),
    "dim_diagnosis": StructType([
        StructField("diagnosis_code", StringType(), True),
        StructField("diagnosis_description", StringType(), True),
        StructField("icd_chapter", StringType(), True),
    ]),
    "dim_intervention_code": StructType([
        StructField("cci_code", StringType(), True),
        StructField("intervention_description", StringType(), True),
    ]),
    "dim_service": StructType([
        StructField("service_id", StringType(), True),
        StructField("service_name", StringType(), True),
        StructField("service_group", StringType(), True),
    ]),
    "dim_disposition": StructType([
        StructField("disposition_code", StringType(), True),
        StructField("disposition_description", StringType(), True),
        StructField("disposition_group", StringType(), True),
    ]),
}

print(f"{len(BRONZE_SCHEMAS)} schemas defined")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Load helper
# 
# `load_table` does the same five things for every table:
# 
# 1. **Check the header.** Read the first line of the CSV and compare the column names and their order with the schema. If anything differs, stop with an error that shows both lists. (With an explicit schema, Spark would otherwise ignore the header names and could load columns in the wrong place without complaining.)
# 2. **Read the CSV** with `header=true` and the explicit schema. Spaces are left as they are (no trimming). `FAILFAST` stops the load if a row has the wrong number of fields, instead of filling the gaps with nulls.
# 3. **Count the CSV rows**, for the check at the end.
# 4. **Add three ingest columns:**
#    - `_ingest_ts`: when this run loaded the data
#    - `_source_file`: the full path of the file the row came from (Spark's `_metadata.file_path`)
#    - `_batch_id`: the batch parameter
# 5. **Write a Delta table** `dbo.<table name>` in overwrite mode, so a rerun replaces the table instead of adding duplicates.


# CELL ********************

def load_table(table_name, schema):
    """Load one CSV from the landing folder into dbo.<table_name> as raw text. Returns the CSV row count."""
    path = f"{source_folder}/{table_name}.csv"

    # 1. Header check: names and order must match the schema exactly
    csv_columns = spark.read.option("header", True).csv(path).columns
    schema_columns = schema.fieldNames()
    if csv_columns != schema_columns:
        raise ValueError(
            f"Header mismatch in {path}\n"
            f"  CSV header ({len(csv_columns)} columns): {csv_columns}\n"
            f"  Schema     ({len(schema_columns)} columns): {schema_columns}"
        )

    # 2. Read with the explicit all-string schema, no type guessing, no trimming
    df = (
        spark.read.format("csv")
        .schema(schema)
        .option("header", True)
        .option("mode", "FAILFAST")                 # stop on a row with the wrong number of fields
        .option("escape", '"')                      # standard CSV quoting ("" inside quotes)
        .option("ignoreLeadingWhiteSpace", False)   # keep spaces exactly as they are
        .option("ignoreTrailingWhiteSpace", False)
        .load(path)
    )

    # 3. Row count of the CSV (header excluded)
    csv_rows = df.count()

    # 4. Ingest columns
    df = (
        df.withColumn("_ingest_ts", F.lit(ingest_ts).cast("timestamp"))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(batch_id))
    )

    # 5. Write to the bronze Delta table (overwrite = rerun-safe)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"dbo.{table_name}")
    )

    print(f"Loaded dbo.{table_name:<24} {csv_rows:>8,} rows  ({len(schema_columns)} columns + 3 ingest columns)")
    return csv_rows

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Load all 13 tables
# 
# Run the helper for each table. If any table fails its header check, the whole run stops there, so a bad file never reaches bronze unnoticed.

# CELL ********************

csv_row_counts = {}
for table_name, schema in BRONZE_SCHEMAS.items():
    csv_row_counts[table_name] = load_table(table_name, schema)

print(f"\nDone: {len(csv_row_counts)} tables loaded into lh_bronze.dbo")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Row count check
# 
# One line per table: the expected row count (from the Phase 1 generator), the rows read from the CSV, and the rows now in the Delta table. **match** is `yes` only if all three agree.
# 
# If any table does not match, the cell raises an error at the end, so a scheduled run shows as failed.

# CELL ********************

EXPECTED_ROWS = {
    "fact_discharge": 60570,
    "fact_diagnosis": 192241,
    "fact_intervention": 21957,
    "fact_scu": 4037,
    "fact_service_transfer": 63683,
    "dim_patient": 55725,
    "dim_institution": 4,
    "dim_date": 807,
    "dim_cmg": 28,
    "dim_diagnosis": 96,
    "dim_intervention_code": 18,
    "dim_service": 12,
    "dim_disposition": 14,
}

print(f"{'table':<24} {'expected':>9} {'csv_rows':>9} {'delta_rows':>10}  match")
print("-" * 62)
mismatches = []
for table_name, expected in EXPECTED_ROWS.items():
    csv_rows = csv_row_counts.get(table_name)
    delta_rows = spark.table(f"dbo.{table_name}").count()
    match = "yes" if expected == csv_rows == delta_rows else "no"
    if match == "no":
        mismatches.append(table_name)
    print(f"{table_name:<24} {expected:>9,} {csv_rows if csv_rows is not None else -1:>9,} {delta_rows:>10,}  {match}")

if mismatches:
    raise ValueError(f"Row count mismatch in: {mismatches}")
print(f"\nAll {len(EXPECTED_ROWS)} tables match.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
