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
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_checks: read-only checks of the bronze layer
# 
# This notebook **only reads** the 13 bronze Delta tables in `lh_bronze.dbo`. It **writes nothing**: no tables, no files, no table properties.
# 
# For each table it reports:
# - **rows**: the row count in the Delta table now
# - **expected**: the row count of the matching CSV in `data/` (header excluded), from the Phase 1 generator
# - **match**: `yes` if rows = expected
# - **version**: the latest Delta version, from `DESCRIBE HISTORY`
# - **_batch_id**: the distinct `_batch_id` values in the table
# 
# **Before you run it**
# - Attach `lh_bronze` as the notebook's **default lakehouse**.
# 
# **Using it for a test**
# - Run it before and after a test load. If a load failed before writing, the table's **version** and **_batch_id** stay the same.

# CELL ********************

# Expected row counts: the data rows (header excluded) in each CSV in data/.
# Same tables, in the same order that nb_bronze_load loads them.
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

print(f"{len(EXPECTED_ROWS)} tables to check")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Check each table
# 
# One read per table: grouping by `_batch_id` gives both the total row count and the distinct batch ids. `DESCRIBE HISTORY` lists Delta versions newest first, so its first row is the latest version.
# 
# A table that does not exist is reported as missing instead of stopping the notebook.

# CELL ********************

results = []
for table_name, expected in EXPECTED_ROWS.items():
    full_name = f"dbo.{table_name}"

    if not spark.catalog.tableExists(full_name):
        results.append({"table": table_name, "rows": None, "expected": expected,
                        "match": "no", "version": None, "batch_ids": "(table missing)"})
        continue

    # Rows per _batch_id: the sum is the row count, the keys are the distinct batch ids
    per_batch = spark.table(full_name).groupBy("_batch_id").count().collect()
    rows = sum(r["count"] for r in per_batch)
    batch_ids = ", ".join(sorted(str(r["_batch_id"]) for r in per_batch))

    # Latest Delta version (DESCRIBE HISTORY is newest first)
    version = spark.sql(f"DESCRIBE HISTORY {full_name} LIMIT 1").first()["version"]

    results.append({"table": table_name, "rows": rows, "expected": expected,
                    "match": "yes" if rows == expected else "no",
                    "version": version, "batch_ids": batch_ids})

print(f"Checked {len(results)} tables")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Summary
# 
# One line per table. The last line says whether every table matches its expected row count.

# CELL ********************

def fmt(value, width):
    return f"{'-' if value is None else f'{value:,}':>{width}}"

print(f"{'table':<24} {'rows':>9} {'expected':>9}  {'match':<5} {'version':>7}  _batch_id")
print("-" * 80)
for r in results:
    print(f"{r['table']:<24} {fmt(r['rows'], 9)} {fmt(r['expected'], 9)}  {r['match']:<5} "
          f"{fmt(r['version'], 7)}  {r['batch_ids']}")

mismatches = [r["table"] for r in results if r["match"] == "no"]
print()
if mismatches:
    print(f"NOT matching ({len(mismatches)}): {', '.join(mismatches)}")
else:
    print(f"All {len(results)} tables match.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
