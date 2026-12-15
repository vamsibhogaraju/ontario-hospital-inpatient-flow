# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3fa5d3f0-e81f-4340-88f0-8e9c1663ac9b",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "126921aa-34d9-4e7f-ab3a-daca96be1870",
# META       "known_lakehouses": [
# META         {
# META           "id": "3fa5d3f0-e81f-4340-88f0-8e9c1663ac9b"
# META         },
# META         {
# META           "id": "64e98cb7-7ef4-45c1-b159-dc4c7c2dc7e5"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_clean: clean the bronze layer into silver
# 
# This notebook reads the 13 bronze tables from **lh_bronze**, cleans them, and writes them to **lh_silver** (schema `dbo`), together with two data quality tables: `dq_issues` (one row per problem found) and `dq_rules` (the rules that were checked).
# 
# The rules come from the profiling notebook (`nb_silver_profile`) and the data dictionary.
# 
# **What happens to a problem**
# 
# | Kind of problem | What silver does |
# |---|---|
# | Spaces, upper/lower case, lost leading zero | **Fixed** in place. Counted and printed, not logged as issues. |
# | Exact duplicate rows, duplicate stays (copy with a new `abstract_id`) | **Removed**, and each removed row is logged in `dq_issues` with action `removed`. |
# | Everything else | **Flagged**: the row stays in silver, logged in `dq_issues` with action `flagged`, and the row gets `dq_has_error` or `dq_has_warning`. |
# 
# **Two severities**
# - **error**: the row stays in silver but is left out of the KPIs in gold.
# - **warning**: the row stays in silver, is logged, and still counts in the KPIs (small timing slips, up to 24 hours).
# 
# **Safety**
# - It only **reads** from lh_bronze. Every write goes through one guard that refuses any table outside lh_silver, and the run stops at the start if the target is not lh_silver. The only other place the guard allows is this run's scratch folder for Spark checkpoints, `lh_silver` Files `_tmp/checkpoints/<run_id>`.
# - `preview_only = True` (the default) runs every step and prints every count, but **writes no tables**. It still uses the scratch folder, which is deleted at the end (section 14).
# - No error is hidden: there is no try/except. Bad values are handled with safe casts (`try_cast`) and logged; anything unexpected stops the run.
# - The checks at the end stop the run **before anything is written** if the numbers do not add up.
# 
# **Keeping Spark light**
# - Big intermediate results are materialized **once** with `checkpoint(eager=True)`: the cleaned tables (before the rules run) and the issue list (in batches of rule results). A checkpoint is saved as files in the run's scratch folder, so it survives when Fabric removes idle executors (a `localCheckpoint` does not: it is lost with its executor). The folder holds scratch files, not tables, so `preview_only` stays safe.
# - Caches are freed (`unpersist`) as soon as they are no longer needed, and the silver tables are built one at a time and not cached.
# - Each heavy step prints a timestamped line at its start and end, like `[14:02:31 UTC | +03:12] fact_discharge: start`. If a run crashes, the last line shows where.
# 
# **Before you run it**
# - Default lakehouse: **lh_silver**. Also add **lh_bronze** to the notebook.
# - Run it once with `preview_only = True`, read the counts, then set it to `False` and run again.


# MARKDOWN ********************

# ## 0. Parameters
# 
# This is the notebook's **parameters cell** (tagged `parameters`), so a pipeline can pass values later.
# - `source_lakehouse`, `source_schema`: where the bronze tables are read from.
# - `target_lakehouse`, `target_schema`: where silver is written. Must be lh_silver, or the run stops.
# - `preview_only`: `True` = run everything and print the counts, write nothing. `False` = write the tables.
# - `fy_start`, `fy_end`: the two fiscal years the data covers (FY2024-25 and FY2025-26). A stay belongs to the fiscal year of its discharge date.

# PARAMETERS CELL ********************

source_lakehouse = "lh_bronze"
source_schema = "dbo"
target_lakehouse = "lh_silver"
target_schema = "dbo"
preview_only = False          # True: run every step, print counts, write nothing
fy_start = "2024-04-01"      # first day of FY2024-25
fy_end = "2026-03-31"        # last day of FY2025-26

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Setup and safety checks
# 
# **What:**
# - Stops the run if the target is not lh_silver, or if source and target are the same lakehouse.
# - Prints the whole Fabric runtime context (`notebookutils.runtime.context`), then reads the default lakehouse from it (`defaultLakehouseName`, with `defaultLakehouseId` shown too).
#   - If a default lakehouse **is** set and it is not lh_silver, the run stops.
#   - If the name is missing or empty, it prints a warning and goes on. Fabric can return an empty name even when lh_silver is pinned as the default, and it is safe to go on: every read and write uses full table names, and the write guard only allows lh_silver.
# - Lists the columns and types of each table (from the data dictionary), and prints the **full name of every table** read and written.
# - Defines `progress(...)`, which prints a line with the time (UTC) and the time since this cell ran. Every heavy step uses it at its start and end.
# - Sets the **checkpoint folder** for this run: `Files/_tmp/checkpoints/<run_id>` in lh_silver, as a full `abfss://` path built from the lakehouse and workspace IDs that `notebookutils.lakehouse.get("lh_silver")` returns. It prints the path, and the command to delete the folder by hand if the run fails before section 14 deletes it.
# - Defines the **write guard**, `check_target(...)`: it allows lh_silver tables and paths inside this run's checkpoint folder, and stops the run for anything else.
# 
# **Why:** the full names (`lakehouse.schema.table`) make it impossible to read or write the wrong lakehouse by accident, whatever the default lakehouse is.


# CELL ********************

from datetime import datetime, timezone
from functools import reduce
import time
import uuid

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

REQUIRED_TARGET = "lh_silver"
if target_lakehouse != REQUIRED_TARGET:
    raise ValueError(f"target_lakehouse is '{target_lakehouse}': this notebook only writes to {REQUIRED_TARGET}. Run stopped.")
if source_lakehouse == target_lakehouse:
    raise ValueError("source_lakehouse and target_lakehouse are the same. Run stopped.")

# Default lakehouse, from the Fabric runtime context (notebookutils first, mssparkutils as a fallback)
_nbu = globals().get("notebookutils") or globals().get("mssparkutils")
runtime_context = _nbu.runtime.context if _nbu is not None else None

print("Fabric runtime context:")
if runtime_context is None:
    print("  (not available: neither notebookutils nor mssparkutils is defined)")
elif hasattr(runtime_context, "items"):
    for _key, _value in sorted(runtime_context.items(), key=lambda kv: str(kv[0])):
        print(f"  {_key}: {_value!r}")
else:
    print(f"  {runtime_context!r}")


def context_value(key):
    """A context value as trimmed text; '' if the key is missing, None or empty."""
    if runtime_context is None or not hasattr(runtime_context, "get"):
        return ""
    value = runtime_context.get(key)
    return "" if value is None else str(value).strip()


default_lakehouse = context_value("defaultLakehouseName")
default_lakehouse_id = context_value("defaultLakehouseId")

if not default_lakehouse:
    print(f"\nWARNING: the runtime context gives no default lakehouse name"
          f" (defaultLakehouseName is missing or empty; defaultLakehouseId: {default_lakehouse_id or 'missing or empty'}).")
    print(f"         Continuing: every read and write uses full table names, and the write guard only allows {REQUIRED_TARGET}.")
elif default_lakehouse != REQUIRED_TARGET:
    raise ValueError(f"The default lakehouse is '{default_lakehouse}', expected {REQUIRED_TARGET}. Run stopped.")
else:
    print(f"\nDefault lakehouse is {REQUIRED_TARGET}: OK")

INGEST_COLS = ["_ingest_ts", "_source_file", "_batch_id"]

# Column kinds: int, dec (decimal), date, dt (date and time), code (upper case), label (text), hash
COLUMNS = {
    "fact_discharge": {
        "abstract_id": "int", "patient_id": "int", "institution_id": "int",
        "admit_datetime": "dt", "admit_category": "code", "entry_code": "code",
        "admit_via_ambulance": "code", "ed_decision_to_admit_datetime": "dt",
        "left_ed_datetime": "dt", "discharge_datetime": "dt",
        "discharge_disposition": "code", "mrp_service_id": "int", "mrdx_code": "code",
        "cmg_code": "code", "comorbidity_level": "int", "riw": "dec", "elos_days": "dec",
        "total_los_days": "int", "acute_los_days": "int", "alc_los_days": "int",
        "scu_hours": "dec", "age_at_admission": "int",
    },
    "fact_diagnosis": {"abstract_id": "int", "diag_seq_num": "int", "diagnosis_code": "code",
                       "diagnosis_type": "code"},
    "fact_intervention": {"abstract_id": "int", "interv_seq_num": "int", "cci_code": "code",
                          "intervention_date": "date", "intervention_location": "label"},
    "fact_scu": {"abstract_id": "int", "scu_seq_num": "int", "scu_unit_type": "label",
                 "scu_admit_datetime": "dt", "scu_discharge_datetime": "dt"},
    "fact_service_transfer": {"abstract_id": "int", "transfer_seq_num": "int", "service_id": "int",
                              "transfer_datetime": "dt"},
    "dim_patient": {"patient_id": "int", "hcn_hash": "hash", "sex": "code", "birth_date": "date",
                    "postal_fsa": "code", "income_quintile": "int"},
    "dim_institution": {"institution_id": "int", "institution_code": "code", "institution_name": "label",
                        "network_name": "label", "setting": "label", "oh_region": "label",
                        "peer_group": "label", "staffed_beds": "int"},
    "dim_date": {"date_key": "int", "date": "date", "calendar_year": "int", "month_num": "int",
                 "month_name": "label", "fiscal_year": "code", "fiscal_period": "int",
                 "fiscal_quarter": "code", "weekday_name": "label", "is_weekend": "int",
                 "is_stat_holiday": "int"},
    "dim_cmg": {"cmg_code": "code", "cmg_description": "label", "case_group": "label",
                "typical_elos_days": "dec", "typical_riw": "dec", "hig_readmission_selected": "code"},
    "dim_diagnosis": {"diagnosis_code": "code", "diagnosis_description": "label", "icd_chapter": "label"},
    "dim_intervention_code": {"cci_code": "code", "intervention_description": "label"},
    "dim_service": {"service_id": "int", "service_name": "label", "service_group": "label"},
    "dim_disposition": {"disposition_code": "code", "disposition_description": "label",
                        "disposition_group": "label"},
}

# Silver type of each decimal column (the data has up to 4 decimals for RIW, 1 for days and hours)
DECIMAL_TYPES = {"riw": "DECIMAL(10,4)", "elos_days": "DECIMAL(8,2)", "scu_hours": "DECIMAL(10,2)",
                 "typical_elos_days": "DECIMAL(8,2)", "typical_riw": "DECIMAL(10,4)"}

CHILD_TABLES = ["fact_diagnosis", "fact_intervention", "fact_scu", "fact_service_transfer"]
DIM_TABLES = [t for t in COLUMNS if t.startswith("dim_")]
TABLE_KEY = {
    "fact_discharge": ["abstract_id"],
    "fact_diagnosis": ["abstract_id", "diag_seq_num"],
    "fact_intervention": ["abstract_id", "interv_seq_num"],
    "fact_scu": ["abstract_id", "scu_seq_num"],
    "fact_service_transfer": ["abstract_id", "transfer_seq_num"],
    **{t: [list(COLUMNS[t])[0]] for t in DIM_TABLES},
}
# "other key" written to dq_issues: the sequence number in child tables, the key in dimensions
OTHER_KEY_COL = {**{t: TABLE_KEY[t][1] for t in CHILD_TABLES}, **{t: TABLE_KEY[t][0] for t in DIM_TABLES}}
# Columns allowed to be blank: ED times exist only for patients who came through the ED
OPTIONAL_COLS = {("fact_discharge", "ed_decision_to_admit_datetime"), ("fact_discharge", "left_ed_datetime")}


def src_name(t):
    return f"{source_lakehouse}.{source_schema}.{t}"


def tgt_name(t):
    return f"{target_lakehouse}.{target_schema}.{t}"


_run_start = time.monotonic()


def progress(message):
    """A timestamped progress line: if the run crashes, the last one shows the step that was running."""
    elapsed = int(time.monotonic() - _run_start)
    print(f"[{datetime.now(timezone.utc):%H:%M:%S} UTC | +{elapsed // 60:02d}:{elapsed % 60:02d}] {message}", flush=True)


OUTPUT_TABLES = list(COLUMNS) + ["dq_issues", "dq_rules"]
run_ts = datetime.now(timezone.utc).replace(microsecond=0)
run_id = f"silver-{run_ts:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"

# ---- checkpoint folder: lh_silver Files/_tmp/checkpoints/<run_id>, as a full abfss path ----
if _nbu is None:
    raise RuntimeError("notebookutils is not available, so the lh_silver checkpoint folder cannot be found. Run stopped.")


def info_value(info, key):
    """A field of a notebookutils.lakehouse.get result (a dict or an object), as trimmed text; '' if missing."""
    value = info.get(key) if hasattr(info, "get") else getattr(info, key, None)
    return "" if value is None else str(value).strip()


silver_info = _nbu.lakehouse.get(target_lakehouse)
silver_lakehouse_id = info_value(silver_info, "id")
silver_workspace_id = info_value(silver_info, "workspaceId") or context_value("currentWorkspaceId")
silver_display_name = info_value(silver_info, "displayName")
if silver_display_name != target_lakehouse or not silver_lakehouse_id or not silver_workspace_id:
    raise ValueError(f"notebookutils.lakehouse.get('{target_lakehouse}') returned name '{silver_display_name}', "
                     f"id '{silver_lakehouse_id}', workspace '{silver_workspace_id}': cannot build the checkpoint folder. Run stopped.")
CHECKPOINT_DIR = (f"abfss://{silver_workspace_id}@onelake.dfs.fabric.microsoft.com/"
                  f"{silver_lakehouse_id}/Files/_tmp/checkpoints/{run_id}")


def check_target(name):
    """The write guard: lh_silver tables, or paths inside this run's checkpoint folder. Anything else stops the run."""
    if "://" in name:
        if name != CHECKPOINT_DIR and not name.startswith(CHECKPOINT_DIR + "/"):
            raise ValueError(f"Refusing to write {name}: the only path allowed is the checkpoint folder {CHECKPOINT_DIR}.")
    elif not name.startswith(REQUIRED_TARGET + "."):
        raise ValueError(f"Refusing to write {name}: only {REQUIRED_TARGET} may be written.")


check_target(CHECKPOINT_DIR)
spark.sparkContext.setCheckpointDir(CHECKPOINT_DIR)

print(f"run_id:            {run_id}")
print(f"mode:              {'PREVIEW ONLY (no tables are written)' if preview_only else 'WRITE'}")
print(f"default lakehouse: {default_lakehouse or 'unknown (not given by the runtime context)'}")
print(f"\nCheckpoint folder (scratch, deleted at the end of the run, also in preview mode):\n  {CHECKPOINT_DIR}")
print("  If the run fails before the end, the folder stays. To delete it, run:")
print(f'  notebookutils.fs.rm("{CHECKPOINT_DIR}", True)')
print(f"\nRead from ({len(COLUMNS)} tables):")
for t in COLUMNS:
    print(f"  {src_name(t)}")
print(f"\nWrite to ({len(OUTPUT_TABLES)} tables, overwrite):")
for t in OUTPUT_TABLES:
    print(f"  {tgt_name(t)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Read the bronze tables
# 
# **What:** reads the 13 bronze tables with their full names and keeps the 3 ingest columns (`_ingest_ts`, `_source_file`, `_batch_id`). The run stops if a table or an expected column is missing.
# 
# It also gives every row an internal row number, `_row_id`, used to tie each problem back to its exact row (even a row whose `abstract_id` is blank). It is the row's position when the table is sorted by all its columns, so it is the same each time Spark recomputes the table. It is never written to silver.
# 
# **Why:** silver must account for every bronze row: kept, or removed and logged. The row numbers make that check exact.
# 
# **Memory:** the bronze rows are cached for sections 3 and 4, and the cache is freed at the end of section 4. Only the row numbers are kept (`checkpoint`), for the end checks in section 11.

# CELL ********************

bronze, bronze_ids, bronze_counts = {}, {}, {}
progress("Read bronze: start")
for t, cols in COLUMNS.items():
    progress(f"  {t}: start")
    df = spark.table(src_name(t))
    absent = [c for c in list(cols) + INGEST_COLS if c not in df.columns]
    if absent:
        raise ValueError(f"{src_name(t)} is missing columns: {', '.join(absent)}. Run stopped.")
    order = [F.col(c).asc_nulls_first() for c in list(cols) + INGEST_COLS]
    bronze[t] = (df.select(*cols, *INGEST_COLS)
                 .withColumn("_row_id", F.row_number().over(Window.orderBy(*order)))
                 .cache())
    # The row numbers alone, kept for the end checks. Computing them also fills the bronze cache.
    bronze_ids[t] = bronze[t].select("_row_id").checkpoint(eager=True)
    bronze_counts[t] = bronze_ids[t].count()
    progress(f"  {t}: done, {src_name(t)} {bronze_counts[t]:,} rows")
progress("Read bronze: done")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Safe fixes
# 
# **What:** for every text value:
# - **trim**: remove spaces (and tabs) at the start and end
# - **blank to null**: a value that is only spaces becomes null (an empty CSV field is already null)
# - **upper case** for code columns (`j18.9` becomes `J18.9`)
# - **leading zero restored** for the 2-digit disposition codes (`5` becomes `05`). Codes are kept as text, so existing leading zeros are never lost.
# 
# The notebook counts and prints how many values each fix changed. These fixes are **not** logged as issues.
# 
# **Why:** these problems have only one sensible fix, and they would otherwise break joins: `J18.9 ` with a trailing space does not match `dim_diagnosis`. Fixes come **before** the type casts in section 4, because a number with a space around it cannot be cast.

# CELL ********************

TRIM_RE = r"^\s+|\s+$"
PAD_2_DIGITS = {("fact_discharge", "discharge_disposition"), ("dim_disposition", "disposition_code")}

fixed, fix_rows = {}, []
progress("Safe fixes: start")
for t, cols in COLUMNS.items():
    progress(f"  {t}: start")
    b = bronze[t]
    values, counters = [], []
    for c, kind in cols.items():
        raw_value = F.col(c)
        trimmed = F.regexp_replace(raw_value, TRIM_RE, "")
        trimmed = F.when(trimmed == "", F.lit(None)).otherwise(trimmed)
        value = F.upper(trimmed) if kind == "code" else trimmed
        counters.append(F.sum((trimmed.isNotNull() & (raw_value != trimmed)).cast("int")).alias(f"{c}|trimmed"))
        counters.append(F.sum((raw_value.isNotNull() & trimmed.isNull()).cast("int")).alias(f"{c}|blank to null"))
        if kind == "code":
            counters.append(F.sum((value != trimmed).cast("int")).alias(f"{c}|upper-cased"))
        if (t, c) in PAD_2_DIGITS:
            counters.append(F.sum(value.rlike("^[0-9]$").cast("int")).alias(f"{c}|leading zero restored"))
            value = F.when(value.rlike("^[0-9]$"), F.lpad(value, 2, "0")).otherwise(value)
        values.append(value.alias(c))
    fixed[t] = b.select("_row_id", *values, *INGEST_COLS)
    for key, n in b.agg(*counters).first().asDict().items():
        if n:
            c, fix = key.split("|")
            fix_rows.append((t, c, fix, n))
    progress(f"  {t}: done")
progress("Safe fixes: done\n")

print(f"{'table':<24} {'column':<32} {'fix':<22} {'values changed':>14}")
for t, c, fix, n in fix_rows:
    print(f"{t:<24} {c:<32} {fix:<22} {n:>14,}")
if not fix_rows:
    print("(no value needed a safe fix)")
fix_totals = {}
for _, _, fix, n in fix_rows:
    fix_totals[fix] = fix_totals.get(fix, 0) + n
print("\nTotals: " + (", ".join(f"{fix} {n:,}" for fix, n in fix_totals.items()) or "none"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Types
# 
# **What:** casts every column to its real type with **safe casts** (`try_cast`), which give null instead of failing:
# 
# | Kind | Silver type |
# |---|---|
# | whole numbers (ids, days, ages, sequence numbers) | `INT`, only if the text is digits (so `4.5` is not quietly cut to `4`) |
# | decimals (`riw`, `elos_days`, `scu_hours`, typical ELOS and RIW) | `DECIMAL`, only if the text looks like `12` or `12.5` |
# | dates | `DATE` |
# | dates and times | `TIMESTAMP` |
# | codes and text | text (already fixed in section 3) |
# 
# A **non-blank value that fails to cast** becomes null in silver, and is logged as an error by rule `BAD_TYPE` (section 7) with the original text as `bad_value`. The cleaned text of each cast column is kept in memory as `<column>__txt`, for that rule only; it is not written.
# 
# **Why:** gold needs real dates and numbers to work out LOS, ages and KPIs. A safe cast means one bad value never stops the run, and it is never lost silently.
# 
# **Memory:** the typed tables are cached (filled by one pass per table, which also counts the failed casts) and kept until the cleaned tables are materialized in section 6. Once a table is typed, its bronze cache is freed.


# CELL ********************

INT_RE = r"^-?[0-9]+$"
DEC_RE = r"^-?[0-9]+(\.[0-9]+)?$"
CASTABLE = {"int", "dec", "date", "dt"}


def cast_expr(c, kind):
    name = f"`{c}`"
    if kind == "int":
        return F.when(F.col(c).rlike(INT_RE), F.expr(f"try_cast({name} AS INT)"))
    if kind == "dec":
        return F.when(F.col(c).rlike(DEC_RE), F.expr(f"try_cast({name} AS {DECIMAL_TYPES[c]})"))
    if kind == "date":
        return F.expr(f"try_cast({name} AS DATE)")
    if kind == "dt":
        return F.expr(f"try_cast({name} AS TIMESTAMP)")
    return F.col(c)


typed0, cast_fail_rows = {}, []
progress("Types: start")
for t, cols in COLUMNS.items():
    progress(f"  {t}: start")
    typed_cols = [cast_expr(c, k).alias(c) for c, k in cols.items()]
    text_cols = [F.col(c).alias(c + "__txt") for c, k in cols.items() if k in CASTABLE]
    typed0[t] = fixed[t].select("_row_id", *typed_cols, *text_cols, *INGEST_COLS).cache()
    castable = [c for c, k in cols.items() if k in CASTABLE]
    # One pass over every table: fills the cache and counts the failed casts
    stats = typed0[t].agg(F.count(F.lit(1)).alias("_rows"),
                          *[F.sum((F.col(c + "__txt").isNotNull() & F.col(c).isNull()).cast("int")).alias(c)
                            for c in castable]).first().asDict()
    typed_rows = stats.pop("_rows")
    cast_fail_rows += [(t, c, n) for c, n in stats.items() if n]
    bronze[t].unpersist()    # the typed cache is filled, so the bronze cache is no longer needed
    progress(f"  {t}: done, {typed_rows:,} rows typed, bronze cache freed")
progress("Types: done\n")

print("Non-blank values that failed to cast (logged as BAD_TYPE errors in section 7):")
for t, c, n in cast_fail_rows:
    print(f"  {t:<24} {c:<32} {n:>9,}")
if not cast_fail_rows:
    print("  none")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Helpers for dq_issues
# 
# `to_issues(...)` turns a set of problem rows into `dq_issues` rows, all with the same columns: the row's `_row_id` (internal), its `_batch_id`, table, rule, severity, action, `abstract_id`, other key (the sequence number in child tables, the key in dimensions, for example `diag_seq_num=2`), column, bad value (as text) and related `abstract_id`.
# 
# `vals(...)` writes the bad value as `column=value; column=value`, so a problem that involves two columns (for example admission and discharge) shows both.

# CELL ********************

def vals(*cols):
    """bad_value text: 'col=value; col=value'."""
    return F.concat_ws("; ", *[F.concat(F.lit(f"{c}="), F.coalesce(F.col(c).cast("string"), F.lit("null")))
                               for c in cols])


def to_issues(df, table, rule_id, severity, action, column_name, bad_value, related=None):
    """dq_issues rows for the problem rows in df (rows of `table`, with _row_id and _batch_id)."""
    key_col = OTHER_KEY_COL.get(table)
    other_key = (F.concat(F.lit(key_col + "="), F.coalesce(F.col(key_col).cast("string"), F.lit("null")))
                 if key_col else F.lit(None).cast("string"))
    abstract = F.col("abstract_id") if "abstract_id" in COLUMNS[table] else F.lit(None)
    return df.select(
        F.col("_row_id"),
        F.col("_batch_id").cast("string").alias("batch_id"),
        F.lit(table).alias("table_name"),
        F.lit(rule_id).alias("rule_id"),
        F.lit(severity).alias("severity"),
        F.lit(action).alias("action"),
        abstract.cast("int").alias("abstract_id"),
        other_key.alias("other_key"),
        column_name.cast("string").alias("column_name"),
        bad_value.cast("string").alias("bad_value"),
        (related if related is not None else F.lit(None)).cast("int").alias("related_abstract_id"),
    )


def union_all(dfs):
    return reduce(DataFrame.unionByName, dfs)


removed_issue_parts = []    # dq_issues rows for removed rows (sections 5 and 6)
print("Helpers defined")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Remove exact duplicate rows
# 
# **What:** in every table, rows that are identical in every column (after the safe fixes; ingest columns ignored) are reduced to one. The first row is kept; each extra copy is removed and logged in `dq_issues` (rule `DUP_EXACT`, action `removed`). For fact tables, `related_abstract_id` is the same `abstract_id`, since the kept row is identical.
# 
# Only the copy is removed, not its child rows: the child rows belong to the kept row, which has the same `abstract_id`.
# 
# **Why:** this was the bronze decision for exact duplicates ("remove them, keep one"). The profiling found none, so this is a guard for future batches. Rows that share a key but differ in other columns are **not** removed here: rule `DUP_KEY` flags them, and the final checks stop the run if `abstract_id` is not unique.
# 
# **Memory:** the removed copies are materialized once (`checkpoint`). The tables without them are not cached here: section 6 materializes the final cleaned tables.

# CELL ********************

def compare_cols(t):
    """Columns used to compare rows: the original text for cast columns, so two different unreadable values stay different."""
    return [c + "__txt" if k in CASTABLE else c for c, k in COLUMNS[t].items()]


typed1, copy_counts = {}, {}
progress("Exact duplicates: start")
for t in COLUMNS:
    progress(f"  {t}: start")
    w = Window.partitionBy(*compare_cols(t)).orderBy("_row_id")
    copies = (typed0[t].withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") > 1)).checkpoint(eager=True)
    related = F.col("abstract_id") if "abstract_id" in COLUMNS[t] else None
    removed_issue_parts.append(to_issues(copies, t, "DUP_EXACT", "error", "removed", F.lit("(all columns)"),
                                         F.lit("identical to a kept row (ingest columns ignored)"), related))
    typed1[t] = typed0[t].join(copies.select("_row_id"), "_row_id", "left_anti")
    copy_counts[t] = copies.count()
    progress(f"  {t}: done, {copy_counts[t]:,} exact copies")
progress("Exact duplicates: done\n")

print(f"{'table':<24} {'exact copies removed':>21}")
for t, n in copy_counts.items():
    print(f"{t:<24} {n:>21,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Remove duplicate stays
# 
# **What:** a duplicate stay is two or more rows in `fact_discharge` with the **same patient, institution, admission date and discharge date** but a **different `abstract_id`** (profiling check 2.27).
# 
# In each group, one stay is kept:
# 1. the copy that **has service transfer rows** (every real stay has at least its admitting service);
# 2. if that does not decide it (all or none of them have service transfer rows), the **lowest `abstract_id`**.
# 
# Every other copy is removed from `fact_discharge` (rule `DUP_STAY`), and **all its rows are removed from the 4 child tables** too (rule `DUP_STAY_CHILD`: diagnosis, intervention, SCU, service transfer). Each removed row is logged in `dq_issues` with action `removed` and the kept stay in `related_abstract_id`.
# 
# Child rows are only removed if no remaining stay uses the same `abstract_id`.
# 
# **Why:** a duplicate stay counts the patient twice: double volume, double bed days and ALC days, and a false 30-day readmission. Its child rows would double the diagnoses and procedures.
# 
# **The cleaned tables, materialized once:** at the end of this section, the 13 cleaned tables (`S`) are materialized with `checkpoint(eager=True)`, and the typed cache from section 4 is freed. The rules, the flags and the checks all read these, so nothing re-reads or re-casts bronze, and every query plan after this point starts from a small, fixed table.


# CELL ********************

STAY_KEYS = ["patient_id", "institution_id", "admit_date", "discharge_date"]
progress("Duplicate stays: start")

fd1 = (typed1["fact_discharge"]
       .withColumn("admit_date", F.to_date("admit_datetime"))
       .withColumn("discharge_date", F.to_date("discharge_datetime")))
has_transfer = (typed1["fact_service_transfer"].select("abstract_id").dropna().distinct()
                .withColumn("_has_st", F.lit(1)))
w_group = Window.partitionBy(*STAY_KEYS)
w_rank = Window.partitionBy(*STAY_KEYS).orderBy(F.col("_has_st").desc(), F.col("abstract_id").asc())

groups = (fd1.dropna(subset=STAY_KEYS + ["abstract_id"])
          .join(has_transfer, "abstract_id", "left")
          .withColumn("_has_st", F.coalesce(F.col("_has_st"), F.lit(0)))
          .withColumn("_n_ids", F.size(F.collect_set("abstract_id").over(w_group)))
          .filter(F.col("_n_ids") > 1)
          .withColumn("_rank", F.dense_rank().over(w_rank))
          .withColumn("_kept_id", F.first("abstract_id").over(w_rank))
          .withColumn("_decided_by", F.when(F.max("_has_st").over(w_group) != F.min("_has_st").over(w_group),
                                            F.lit("service transfer rows")).otherwise(F.lit("lowest abstract_id")))
          .checkpoint(eager=True))
stay_copies = groups.filter(F.col("_rank") > 1)
progress("  duplicate stay groups: done")

removed_issue_parts.append(to_issues(
    stay_copies, "fact_discharge", "DUP_STAY", "error", "removed", F.lit("abstract_id"),
    F.concat(F.lit("duplicate of abstract_id "), F.col("_kept_id").cast("string"), F.lit(" (kept by "),
             F.col("_decided_by"), F.lit("); "), vals(*STAY_KEYS)),
    F.col("_kept_id")))

# abstract_ids that are gone from fact_discharge: their child rows go too
remaining_ids = typed1["fact_discharge"].join(stay_copies.select("_row_id"), "_row_id", "left_anti").select("abstract_id")
removed_stay_ids = (stay_copies.select("abstract_id", "_kept_id")
                    .join(remaining_ids, "abstract_id", "left_anti")
                    .dropDuplicates(["abstract_id"]).checkpoint(eager=True))
progress("  removed abstract_ids: done")

removed_rows = {"fact_discharge": stay_copies.select("_row_id")}
child_removed_counts = {}
for t in CHILD_TABLES:
    progress(f"  {t}: start")
    child_copies = typed1[t].join(removed_stay_ids, "abstract_id", "inner").checkpoint(eager=True)
    removed_issue_parts.append(to_issues(
        child_copies, t, "DUP_STAY_CHILD", "error", "removed", F.lit("abstract_id"),
        F.concat(F.lit("child row of removed duplicate stay; kept stay is "), F.col("_kept_id").cast("string")),
        F.col("_kept_id")))
    removed_rows[t] = child_copies.select("_row_id")
    child_removed_counts[t] = child_copies.count()
    progress(f"  {t}: done, {child_removed_counts[t]:,} child rows of removed stays")
progress("Duplicate stays: done")

# The cleaned tables, materialized once (no lakehouse write). Everything after this reads S, not bronze.
S = {}
progress("Materialize the cleaned tables: start")
for t in COLUMNS:
    progress(f"  {t}: start")
    df = typed1[t]
    if t in removed_rows:
        df = df.join(removed_rows[t], "_row_id", "left_anti")
    S[t] = df.checkpoint(eager=True)
    progress(f"  {t}: done")
for t in COLUMNS:
    typed0[t].unpersist()
progress("Materialize the cleaned tables: done, typed cache freed\n")

n_groups = groups.select(*STAY_KEYS).distinct().count()
decided = {r["_decided_by"]: r["n"] for r in groups.select(*STAY_KEYS, "_decided_by").distinct()
           .groupBy("_decided_by").agg(F.count(F.lit(1)).alias("n")).collect()}
print(f"Duplicate stay groups: {n_groups:,}")
print(f"  kept copy decided by service transfer rows: {decided.get('service transfer rows', 0):,}")
print(f"  kept copy decided by lowest abstract_id:    {decided.get('lowest abstract_id', 0):,}")
print(f"fact_discharge rows removed: {stay_copies.count():,}")
for t, n in child_removed_counts.items():
    print(f"{t} rows removed: {n:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Rules
# 
# **What:** one list of rules. Each rule has a `rule_id`, a plain description, the table it checks, a severity, the **profiling check** it comes from (numbers from the Dec 11 run of `nb_silver_profile`) and the main column. Each rule is a small query that returns the rows that break it.
# 
# | Severity | Meaning |
# |---|---|
# | **error** | The row stays in silver, flagged, and is left out of the KPIs in gold. |
# | **warning** | The row stays in silver, logged, and still counts in the KPIs. |
# 
# - **Timing rules with a 24-hour limit** come in pairs: `..._MINOR` (warning, gap up to 24 hours, or up to 1 day for intervention dates) and the same rule without `_MINOR` (error, bigger gap). Example: an SCU visit that ends 3 hours after discharge is a warning; 3 days after is an error.
# - **Extra rules**: the other profiling checks, which you said passed with 0 rows, are kept as error rules so future batches are checked too. Their profiling number is marked `(extra)`. If one of them finds issues in the preview, it did not really pass in profiling: review it before writing.
# - **Codes are checked for format first.** A code that is not well formed (for example `XXX`) is logged once, by the format rule; the "not in dimension" rule only checks well-formed codes.
# - **Not a rule:** profiling check 7.09 (`scu_hours` does not match the total SCU visit hours), which failed in profiling and was not chosen as a rule; 7.07 and 5.12 cover the impossible cases. 4.07 was removed from profiling.
# - **Removal rules** (`DUP_EXACT`, `DUP_STAY`, `DUP_STAY_CHILD`) are listed too, with action `removed`. They ran in sections 5 and 6.
# 
# All rules run on the data **after** the duplicates are removed. The full list is printed below and written to `dq_rules`.
# 
# This cell only defines the rules; nothing runs yet. The shared views many rules use (`FD`, `FDP`, `STAYS`, `DX`, `ALC`) are cached when the rules first run in section 8, and freed at the end of that section.


# CELL ********************

ICD10CA_RE = r"^[A-Z][0-9]{2}(\.[0-9A-Z]{1,4})?$"
CMG_RE = r"^S[0-9]{2}$"
CCI_RE = r"^[1-8]\.[A-Z]{2}\.[0-9]{2}(\.[A-Z0-9-]+)?$"
DISP_RE = r"^[0-9]{2}$"
FY_START, FY_END = F.to_date(F.lit(fy_start)), F.to_date(F.lit(fy_end))
DEATH_CODES = ["72", "73", "74", "08"]
FEMALE_DX_RE, MALE_DX_RE = r"^(O|Z37|D25)", r"^C61"
FEMALE_CCI_RE, MALE_CCI_RE = r"^(5\.MD\.|1\.RM\.)", r"^1\.QT\."


def hours_between(later, earlier):
    return (F.col(later).cast("long") - F.col(earlier).cast("long")) / 3600.0


# ---- shared views of the silver data (after duplicates are removed) ----
FD = (S["fact_discharge"]
      .withColumn("admit_date", F.to_date("admit_datetime"))
      .withColumn("discharge_date", F.to_date("discharge_datetime"))
      .cache())

PAT = (S["dim_patient"].filter(F.col("patient_id").isNotNull()).dropDuplicates(["patient_id"])
       .select("patient_id", F.col("sex").alias("pat_sex"), F.col("birth_date").alias("pat_birth_date")))
_a, _b = F.col("admit_date"), F.col("pat_birth_date")
_birthday_not_reached = (F.month(_a) < F.month(_b)) | ((F.month(_a) == F.month(_b)) & (F.dayofmonth(_a) < F.dayofmonth(_b)))
FDP = (FD.join(PAT, "patient_id", "left")
       .withColumn("calc_age", F.year(_a) - F.year(_b) - F.when(_birthday_not_reached, 1).otherwise(0))
       .cache())

# One stay window per abstract_id, for the child tables
STAYS = (FD.filter(F.col("abstract_id").isNotNull()).dropDuplicates(["abstract_id"])
         .select("abstract_id", F.col("admit_datetime").alias("stay_admit"),
                 F.col("discharge_datetime").alias("stay_discharge"),
                 F.col("admit_date").alias("stay_admit_date"),
                 F.col("discharge_date").alias("stay_discharge_date"))
         .cache())


def with_stay(t):
    return S[t].join(STAYS, "abstract_id", "inner")


DX = (S["fact_diagnosis"].filter(F.col("abstract_id").isNotNull()).groupBy("abstract_id")
      .agg(F.sum((F.col("diagnosis_type") == "M").cast("int")).alias("n_m"),
           F.sum(F.col("diagnosis_type").isin("1", "2").cast("int")).alias("n_type12"),
           F.max(F.when(F.col("diagnosis_type") == "M", F.col("diagnosis_code"))).alias("m_code"))
      .cache())
FD_DX = FD.filter(F.col("abstract_id").isNotNull()).join(DX, "abstract_id", "left")

_w_st = Window.partitionBy("abstract_id").orderBy("transfer_seq_num")
ALC = (S["fact_service_transfer"].filter(F.col("abstract_id").isNotNull())
       .withColumn("_next", F.lead("transfer_datetime").over(_w_st))
       .filter(F.col("service_id") == 99)
       .join(STAYS.select("abstract_id", "stay_discharge"), "abstract_id", "inner")
       .withColumn("_end", F.coalesce(F.col("_next"), F.col("stay_discharge")))
       .groupBy("abstract_id")
       .agg(F.count(F.lit(1)).alias("n_alc_rows"),
            F.sum(F.datediff(F.to_date("_end"), F.to_date("transfer_datetime"))).alias("alc_days_calc"))
       .cache())
FD_ALC = FD.filter(F.col("abstract_id").isNotNull()).join(ALC, "abstract_id", "left")


def dim_keys(t, c):
    return S[t].select(F.col(c).alias("_k")).dropna().distinct()


def not_in_dim(df, col, dim_t, dim_c, fmt=None):
    d = df.filter(F.col(col).isNotNull())
    if fmt:
        d = d.filter(F.col(col).rlike(fmt))
    return d.join(dim_keys(dim_t, dim_c), F.col(col) == F.col("_k"), "left_anti")


def bad(df, *cols):
    """Add the bad_value text for the given columns."""
    return df.withColumn("_bad", vals(*cols))


def by_gap(df, gap_name, gap, minor, limit, *show):
    """Rows with a positive gap: up to `limit` (minor = warning) or over `limit` (error)."""
    d = df.withColumn(gap_name, F.round(gap, 2)).filter(F.col(gap_name) > 0)
    d = d.filter(F.col(gap_name) <= limit) if minor else d.filter(F.col(gap_name) > limit)
    return bad(d, *show, gap_name)


RULES = []


def add_rule(rule_id, table, severity, check, column, description, build, action="flagged"):
    if any(r["rule_id"] == rule_id for r in RULES):
        raise ValueError(f"duplicate rule_id {rule_id}")
    if severity not in ("error", "warning"):
        raise ValueError(f"bad severity for {rule_id}")
    RULES.append({"rule_id": rule_id, "table_name": table, "severity": severity, "profile_check": check,
                  "column_name": column, "description": description, "build": build, "action": action})


EXTRA = " (extra)"
ALL = "(all tables)"

# ---- removal rules (already applied in sections 5 and 6) ----
add_rule("DUP_EXACT", ALL, "error", "2.01-2.13" + EXTRA, "(all columns)",
         "Exact duplicate row: identical in every column. Extra copies removed, one kept.", None, "removed")
add_rule("DUP_STAY", "fact_discharge", "error", "2.27, 2.28",
         "abstract_id", "Duplicate stay: same patient, institution, admit date and discharge date, different abstract_id. "
         "Copy removed; kept the one with service transfer rows, else the lowest abstract_id.", None, "removed")
add_rule("DUP_STAY_CHILD", "(child tables)", "error", "2.27, 7.13", "abstract_id",
         "Child row (diagnosis, intervention, SCU, service transfer) of a removed duplicate stay. Removed.",
         None, "removed")


# ---- every table ----
OWN_BLANK_RULE = {("fact_discharge", "mrp_service_id"), ("fact_discharge", "elos_days")}


def blank_required():
    out = {}
    for t, cols in COLUMNS.items():
        parts = [S[t].filter(F.col(c + "__txt" if k in CASTABLE else c).isNull())
                 .withColumn("_col", F.lit(c)).withColumn("_bad", F.lit("blank"))
                 for c, k in cols.items() if (t, c) not in OPTIONAL_COLS and (t, c) not in OWN_BLANK_RULE]
        if parts:
            out[t] = union_all(parts)
    return out


def bad_type():
    out = {}
    for t, cols in COLUMNS.items():
        parts = [S[t].filter(F.col(c + "__txt").isNotNull() & F.col(c).isNull())
                 .withColumn("_col", F.lit(c)).withColumn("_bad", F.col(c + "__txt"))
                 for c, k in cols.items() if k in CASTABLE]
        if parts:
            out[t] = union_all(parts)
    return out


def duplicate_keys():
    out = {}
    for t in COLUMNS:
        key = TABLE_KEY[t]
        out[t] = (S[t].dropna(subset=key)
                  .withColumn("_n", F.count(F.lit(1)).over(Window.partitionBy(*key)))
                  .filter(F.col("_n") > 1)
                  .withColumn("_col", F.lit(", ".join(key)))
                  .withColumn("_bad", F.concat(vals(*key), F.lit("; rows with this key="), F.col("_n").cast("string"))))
    return out


add_rule("BLANK_REQUIRED", ALL, "error", "1.xx" + EXTRA, "(see column_name)",
         "A required column is blank (all columns except the ED times; mrp_service_id and elos_days have their own rules).",
         blank_required)
add_rule("BAD_TYPE", ALL, "error", "4.xx, 5.xx parse checks" + EXTRA, "(see column_name)",
         "A non-blank value does not cast to its type (number, date, date and time). It is null in silver.", bad_type)
add_rule("DUP_KEY", ALL, "error", "2.14-2.26" + EXTRA, "(table key)",
         "Two or more rows share the table's key (after duplicates are removed).", duplicate_keys)

# ---- fact_discharge: blanks, codes ----
add_rule("FD_BLANK_MRP_SERVICE", "fact_discharge", "error", "1.01", "mrp_service_id",
         "Most responsible provider service is blank.",
         lambda: FD.filter(F.col("mrp_service_id__txt").isNull()).withColumn("_bad", F.lit("blank")))
add_rule("FD_BLANK_ELOS", "fact_discharge", "error", "1.02", "elos_days",
         "Expected length of stay is blank (grouping failed).",
         lambda: FD.filter(F.col("elos_days__txt").isNull()).withColumn("_bad", F.lit("blank")))

# ---- code formats (table, column, regex, profiling check) ----
FORMAT_RULES = [
    ("FD_MRDX_BAD_FORMAT", "fact_discharge", "mrdx_code", ICD10CA_RE, "3.01", "Most responsible diagnosis is not a valid ICD-10-CA code."),
    ("DX_CODE_BAD_FORMAT", "fact_diagnosis", "diagnosis_code", ICD10CA_RE, "3.02", "Diagnosis code is not a valid ICD-10-CA code."),
    ("DIMDX_CODE_BAD_FORMAT", "dim_diagnosis", "diagnosis_code", ICD10CA_RE, "3.03" + EXTRA, "dim_diagnosis code is not a valid ICD-10-CA code."),
    ("FD_CMG_BAD_FORMAT", "fact_discharge", "cmg_code", CMG_RE, "3.04" + EXTRA, "CMG code is not S + 2 digits."),
    ("DIMCMG_CODE_BAD_FORMAT", "dim_cmg", "cmg_code", CMG_RE, "3.05" + EXTRA, "dim_cmg code is not S + 2 digits."),
    ("INT_CCI_BAD_FORMAT", "fact_intervention", "cci_code", CCI_RE, "3.06" + EXTRA, "CCI code is not in CCI format (like 1.VA.53)."),
    ("DIMCCI_CODE_BAD_FORMAT", "dim_intervention_code", "cci_code", CCI_RE, "3.07" + EXTRA, "dim_intervention_code CCI code is not in CCI format."),
    ("FD_DISPOSITION_BAD_FORMAT", "fact_discharge", "discharge_disposition", DISP_RE, "3.08" + EXTRA, "Discharge disposition is not 2 digits."),
    ("DIMDISP_CODE_BAD_FORMAT", "dim_disposition", "disposition_code", DISP_RE, "3.09" + EXTRA, "dim_disposition code is not 2 digits."),
    ("PAT_FSA_BAD_FORMAT", "dim_patient", "postal_fsa", r"^[KLMNP][0-9][A-Z]$", "3.10" + EXTRA, "Postal area is not an Ontario FSA (K, L, M, N or P, digit, letter)."),
    ("PAT_HCN_BAD_FORMAT", "dim_patient", "hcn_hash", r"^[0-9a-f]{12}$", "3.11" + EXTRA, "Health card hash is not 12 lower-case hex characters."),
    ("INST_CODE_BAD_FORMAT", "dim_institution", "institution_code", r"^[A-Z]{3}$", "3.12" + EXTRA, "Institution code is not 3 letters."),
    ("DATE_FY_BAD_FORMAT", "dim_date", "fiscal_year", r"^FY[0-9]{4}-[0-9]{2}$", "3.13" + EXTRA, "Fiscal year label is not like FY2024-25."),
    ("DATE_QUARTER_BAD_FORMAT", "dim_date", "fiscal_quarter", r"^Q[1-4]$", "3.14" + EXTRA, "Fiscal quarter is not Q1 to Q4."),
]
for rid, t, c, regex, chk, desc in FORMAT_RULES:
    add_rule(rid, t, "error", chk, c, desc,
             lambda t=t, c=c, regex=regex: bad(S[t].filter(F.col(c).isNotNull() & ~F.col(c).rlike(regex)), c))

# ---- allowed values ----
ALLOWED_RULES = [
    ("FD_ADMIT_CATEGORY_INVALID", "fact_discharge", "admit_category", ["L", "U", "N"], "3.15"),
    ("FD_ENTRY_CODE_INVALID", "fact_discharge", "entry_code", ["E", "D", "C", "P", "N"], "3.16"),
    ("FD_AMBULANCE_INVALID", "fact_discharge", "admit_via_ambulance", ["G", "A", "N"], "3.17"),
    ("DX_TYPE_INVALID", "fact_diagnosis", "diagnosis_type", ["M", "1", "2", "3"], "3.18"),
    ("PAT_SEX_INVALID", "dim_patient", "sex", ["F", "M", "O", "U"], "3.19"),
    ("CMG_HIG_FLAG_INVALID", "dim_cmg", "hig_readmission_selected", ["Y", "N"], "3.20"),
    ("SCU_UNIT_TYPE_INVALID", "fact_scu", "scu_unit_type",
     ["Medical/Surgical ICU", "Surgical ICU", "Coronary Care Unit", "Neonatal ICU"], "3.21"),
    ("INT_LOCATION_INVALID", "fact_intervention", "intervention_location",
     ["Operating Room", "Endoscopy Suite", "Cardiac Cath Lab", "Delivery Room", "ICU", "Inpatient Unit"], "3.22"),
    ("INST_SETTING_INVALID", "dim_institution", "setting", ["Urban", "Suburban", "Rural"], "3.23"),
]
for rid, t, c, allowed, chk in ALLOWED_RULES:
    add_rule(rid, t, "error", chk + EXTRA, c, f"{c} is not one of: {', '.join(allowed)}.",
             lambda t=t, c=c, a=allowed: bad(S[t].filter(F.col(c).isNotNull() & ~F.col(c).isin(a)), c))

# ---- dates and ages ----
add_rule("FD_DISCHARGE_BEFORE_ADMIT", "fact_discharge", "error", "4.01", "discharge_datetime",
         "Discharge date and time is before admission.",
         lambda: bad(FD.filter(F.col("discharge_datetime") < F.col("admit_datetime")), "admit_datetime", "discharge_datetime"))
add_rule("FD_DISCHARGE_OUTSIDE_FY", "fact_discharge", "error", "4.02", "discharge_datetime",
         f"Discharge date is outside the 2 fiscal years ({fy_start} to {fy_end}).",
         lambda: bad(FD.filter((F.col("discharge_date") < FY_START) | (F.col("discharge_date") > FY_END)), "discharge_datetime"))
add_rule("FD_ADMIT_AFTER_FY", "fact_discharge", "error", "4.03" + EXTRA, "admit_datetime",
         f"Admission date is after the end of the fiscal years ({fy_end}).",
         lambda: bad(FD.filter(F.col("admit_date") > FY_END), "admit_datetime"))
add_rule("FD_BIRTH_AFTER_ADMIT", "fact_discharge", "error", "4.04" + EXTRA, "birth_date (dim_patient)",
         "Patient's birth date (dim_patient) is after the admission date.",
         lambda: bad(FDP.filter(F.col("pat_birth_date") > F.col("admit_date")), "admit_date", "pat_birth_date"))
add_rule("FD_AGE_OUT_OF_RANGE", "fact_discharge", "error", "4.05", "age_at_admission",
         "age_at_admission is below 0 or above 120.",
         lambda: bad(FD.filter((F.col("age_at_admission") < 0) | (F.col("age_at_admission") > 120)), "age_at_admission"))
add_rule("FD_BIRTH_AGE_OVER_120", "fact_discharge", "error", "4.06" + EXTRA, "age_at_admission",
         "Age worked out from the birth date is above 120 at admission.",
         lambda: bad(FDP.filter(F.col("calc_age") > 120), "pat_birth_date", "calc_age"))
add_rule("FD_AGE_MISMATCH", "fact_discharge", "error", "4.08", "age_at_admission",
         "age_at_admission differs by more than 1 year from the age worked out from the birth date.",
         lambda: bad(FDP.filter(F.abs(F.col("age_at_admission") - F.col("calc_age")) > 1),
                     "age_at_admission", "calc_age", "pat_birth_date"))

# ---- emergency department times ----
_is_ed = F.col("entry_code") == "E"
add_rule("FD_ED_NO_DECISION_TIME", "fact_discharge", "error", "4.09" + EXTRA, "ed_decision_to_admit_datetime",
         "ED arrival (entry_code E) with no readable decision-to-admit time.",
         lambda: bad(FD.filter(_is_ed & F.col("ed_decision_to_admit_datetime").isNull()), "ed_decision_to_admit_datetime__txt"))
add_rule("FD_ED_NO_LEFT_ED_TIME", "fact_discharge", "error", "4.10", "left_ed_datetime",
         "ED arrival (entry_code E) with no readable left-ED time.",
         lambda: bad(FD.filter(_is_ed & F.col("left_ed_datetime").isNull()), "left_ed_datetime__txt"))
add_rule("FD_NON_ED_HAS_ED_TIMES", "fact_discharge", "error", "4.11" + EXTRA, "entry_code",
         "Not an ED arrival, but has ED times.",
         lambda: bad(FD.filter(F.col("entry_code").isNotNull() & ~_is_ed
                               & (F.col("ed_decision_to_admit_datetime").isNotNull() | F.col("left_ed_datetime").isNotNull())),
                     "entry_code", "ed_decision_to_admit_datetime", "left_ed_datetime"))
add_rule("FD_ED_LEFT_BEFORE_DECISION", "fact_discharge", "error", "4.12", "left_ed_datetime",
         "Left the ED before the decision to admit (negative boarding time).",
         lambda: bad(FD.filter(F.col("left_ed_datetime") < F.col("ed_decision_to_admit_datetime")),
                     "ed_decision_to_admit_datetime", "left_ed_datetime"))
add_rule("FD_ED_LEFT_AFTER_DISCHARGE", "fact_discharge", "error", "4.13", "left_ed_datetime",
         "Left the ED after discharge.",
         lambda: bad(FD.filter(F.col("left_ed_datetime") > F.col("discharge_datetime")), "left_ed_datetime", "discharge_datetime"))

# ---- dim_date consistency ----
_dd_year = F.when(F.month("date") >= 4, F.year("date")).otherwise(F.year("date") - 1)
_expected_fy = F.concat(F.lit("FY"), _dd_year.cast("string"), F.lit("-"), F.lpad(((_dd_year + 1) % 100).cast("string"), 2, "0"))
add_rule("DATE_KEY_MISMATCH", "dim_date", "error", "4.14" + EXTRA, "date_key", "date_key is not the date as yyyyMMdd.",
         lambda: bad(S["dim_date"].filter(F.date_format("date", "yyyyMMdd").cast("int") != F.col("date_key")), "date_key", "date"))
add_rule("DATE_FY_MISMATCH", "dim_date", "error", "4.15" + EXTRA, "fiscal_year", "fiscal_year does not match the date (April to March).",
         lambda: bad(S["dim_date"].filter(F.col("fiscal_year") != _expected_fy), "date", "fiscal_year"))
add_rule("DATE_WEEKEND_MISMATCH", "dim_date", "error", "4.16" + EXTRA, "is_weekend", "is_weekend does not match the weekday.",
         lambda: bad(S["dim_date"].filter(F.col("is_weekend") != F.dayofweek("date").isin(1, 7).cast("int")), "date", "is_weekend"))

# ---- length of stay and numbers ----
_los_from_dates = F.greatest(F.datediff("discharge_date", "admit_date"), F.lit(1))
add_rule("FD_LOS_DATE_MISMATCH", "fact_discharge", "error", "5.01", "total_los_days",
         "total_los_days is not discharge date minus admission date (minimum 1). Checked when discharge is not before admission.",
         lambda: bad(FD.filter((F.col("discharge_date") >= F.col("admit_date")) & (F.col("total_los_days") != _los_from_dates))
                     .withColumn("los_from_dates", _los_from_dates), "total_los_days", "los_from_dates"))
add_rule("FD_LOS_PARTS_MISMATCH", "fact_discharge", "error", "5.02", "total_los_days",
         "acute_los_days + alc_los_days is not total_los_days.",
         lambda: bad(FD.filter(F.col("acute_los_days") + F.col("alc_los_days") != F.col("total_los_days")),
                     "acute_los_days", "alc_los_days", "total_los_days"))
add_rule("FD_ALC_NEGATIVE", "fact_discharge", "error", "5.03" + EXTRA, "alc_los_days", "alc_los_days is negative.",
         lambda: bad(FD.filter(F.col("alc_los_days") < 0), "alc_los_days"))
add_rule("FD_ALC_GT_TOTAL", "fact_discharge", "error", "5.04", "alc_los_days", "alc_los_days is greater than total_los_days.",
         lambda: bad(FD.filter(F.col("alc_los_days") > F.col("total_los_days")), "alc_los_days", "total_los_days"))
add_rule("FD_TOTAL_LOS_BELOW_1", "fact_discharge", "error", "5.05" + EXTRA, "total_los_days", "total_los_days is below 1.",
         lambda: bad(FD.filter(F.col("total_los_days") < 1), "total_los_days"))
add_rule("FD_ACUTE_NEGATIVE", "fact_discharge", "error", "5.06" + EXTRA, "acute_los_days", "acute_los_days is negative.",
         lambda: bad(FD.filter(F.col("acute_los_days") < 0), "acute_los_days"))
add_rule("FD_VERY_LONG_STAY", "fact_discharge", "warning", "5.07" + EXTRA, "total_los_days",
         "total_los_days is over 365. Long stays can be real (often ALC), so this is a warning to review, not an error.",
         lambda: bad(FD.filter(F.col("total_los_days") > 365), "total_los_days"))
add_rule("FD_COMORBIDITY_RANGE", "fact_discharge", "error", "5.08" + EXTRA, "comorbidity_level", "comorbidity_level is outside 0 to 4.",
         lambda: bad(FD.filter(~F.col("comorbidity_level").between(0, 4)), "comorbidity_level"))
add_rule("FD_RIW_NOT_POSITIVE", "fact_discharge", "error", "5.09" + EXTRA, "riw", "riw is zero or negative.",
         lambda: bad(FD.filter(F.col("riw") <= 0), "riw"))
add_rule("FD_ELOS_NOT_POSITIVE", "fact_discharge", "error", "5.10" + EXTRA, "elos_days", "elos_days is zero or negative.",
         lambda: bad(FD.filter(F.col("elos_days") <= 0), "elos_days"))
add_rule("FD_SCU_HOURS_NEGATIVE", "fact_discharge", "error", "5.11" + EXTRA, "scu_hours", "scu_hours is negative.",
         lambda: bad(FD.filter(F.col("scu_hours") < 0), "scu_hours"))
for _minor in (True, False):
    add_rule("FD_SCU_HOURS_GT_STAY" + ("_MINOR" if _minor else ""), "fact_discharge",
             "warning" if _minor else "error", "5.12", "scu_hours",
             f"scu_hours is longer than the whole stay by {'up to 24 hours' if _minor else 'more than 24 hours'}.",
             lambda m=_minor: by_gap(FD.filter(F.col("discharge_datetime") >= F.col("admit_datetime")), "excess_hours",
                                     F.col("scu_hours") - hours_between("discharge_datetime", "admit_datetime"), m, 24,
                                     "scu_hours", "admit_datetime", "discharge_datetime"))
add_rule("PAT_INCOME_QUINTILE_RANGE", "dim_patient", "error", "5.13" + EXTRA, "income_quintile", "income_quintile is outside 1 to 5.",
         lambda: bad(S["dim_patient"].filter(~F.col("income_quintile").between(1, 5)), "income_quintile"))
add_rule("INST_BEDS_NOT_POSITIVE", "dim_institution", "error", "5.14" + EXTRA, "staffed_beds", "staffed_beds is zero or negative.",
         lambda: bad(S["dim_institution"].filter(F.col("staffed_beds") <= 0), "staffed_beds"))
add_rule("CMG_TYPICAL_NOT_POSITIVE", "dim_cmg", "error", "5.15" + EXTRA, "typical_elos_days",
         "typical_elos_days or typical_riw is zero or negative.",
         lambda: bad(S["dim_cmg"].filter((F.col("typical_elos_days") <= 0) | (F.col("typical_riw") <= 0)),
                     "typical_elos_days", "typical_riw"))
for _i, _t in enumerate(CHILD_TABLES):
    _seq = TABLE_KEY[_t][1]
    add_rule(f"{_t.upper().replace('FACT_', '')}_SEQ_BELOW_1", _t, "error", f"5.{16 + _i}" + EXTRA, _seq,
             f"{_seq} is below 1.", lambda t=_t, s=_seq: bad(S[t].filter(F.col(s) < 1), s))

# ---- links to dimensions (well-formed codes only, where a format rule exists) ----
LINK_RULES = [
    ("FD_INSTITUTION_NOT_IN_DIM", "fact_discharge", "institution_id", "dim_institution", "institution_id", None, "6.01" + EXTRA),
    ("FD_PATIENT_NOT_IN_DIM", "fact_discharge", "patient_id", "dim_patient", "patient_id", None, "6.02" + EXTRA),
    ("FD_CMG_NOT_IN_DIM", "fact_discharge", "cmg_code", "dim_cmg", "cmg_code", CMG_RE, "6.03" + EXTRA),
    ("FD_MRDX_NOT_IN_DIM", "fact_discharge", "mrdx_code", "dim_diagnosis", "diagnosis_code", ICD10CA_RE, "6.04"),
    ("FD_MRP_SERVICE_NOT_IN_DIM", "fact_discharge", "mrp_service_id", "dim_service", "service_id", None, "6.05" + EXTRA),
    ("FD_DISPOSITION_NOT_IN_DIM", "fact_discharge", "discharge_disposition", "dim_disposition", "disposition_code", DISP_RE, "6.06"),
    ("DX_CODE_NOT_IN_DIM", "fact_diagnosis", "diagnosis_code", "dim_diagnosis", "diagnosis_code", ICD10CA_RE, "6.07"),
    ("INT_CCI_NOT_IN_DIM", "fact_intervention", "cci_code", "dim_intervention_code", "cci_code", CCI_RE, "6.08" + EXTRA),
    ("INT_DATE_NOT_IN_DIM", "fact_intervention", "intervention_date", "dim_date", "date", None, "6.09" + EXTRA),
    ("ST_SERVICE_NOT_IN_DIM", "fact_service_transfer", "service_id", "dim_service", "service_id", None, "6.10" + EXTRA),
]
for rid, t, c, dt_, dc, fmt, chk in LINK_RULES:
    add_rule(rid, t, "error", chk, c, f"{c} is not in {dt_}.{dc}.",
             lambda t=t, c=c, dt_=dt_, dc=dc, fmt=fmt: bad(not_in_dim(S[t], c, dt_, dc, fmt), c))
add_rule("FD_ADMIT_DATE_NOT_IN_DIM", "fact_discharge", "error", "6.11" + EXTRA, "admit_datetime", "Admission date is not in dim_date.",
         lambda: bad(not_in_dim(FD, "admit_date", "dim_date", "date"), "admit_date"))
add_rule("FD_DISCHARGE_DATE_NOT_IN_DIM", "fact_discharge", "error", "6.12" + EXTRA, "discharge_datetime", "Discharge date is not in dim_date.",
         lambda: bad(not_in_dim(FD, "discharge_date", "dim_date", "date"), "discharge_date"))
for _i, _t in enumerate(CHILD_TABLES):
    add_rule(f"{_t.upper().replace('FACT_', '')}_ORPHAN", _t, "error", f"6.{13 + _i}" + EXTRA, "abstract_id",
             "Child row whose abstract_id is not in fact_discharge.",
             lambda t=_t: bad(not_in_dim(S[t], "abstract_id", "fact_discharge", "abstract_id"), "abstract_id"))

# ---- diagnoses ----
add_rule("FD_NO_MRDX_DIAGNOSIS", "fact_discharge", "error", "7.01", "mrdx_code",
         "The abstract has no type M (most responsible) diagnosis in fact_diagnosis.",
         lambda: FD_DX.filter(F.coalesce(F.col("n_m"), F.lit(0)) == 0).withColumn("_bad", F.lit("type M diagnoses=0")))
add_rule("FD_MULTIPLE_MRDX_DIAGNOSES", "fact_discharge", "error", "7.02", "mrdx_code",
         "The abstract has more than one type M diagnosis.",
         lambda: bad(FD_DX.filter(F.col("n_m") > 1), "n_m"))
add_rule("DX_MRDX_NOT_SEQ_1", "fact_diagnosis", "error", "7.03" + EXTRA, "diagnosis_type",
         "Type M diagnosis is not sequence 1, or sequence 1 is not type M.",
         lambda: bad(S["fact_diagnosis"].filter(((F.col("diagnosis_type") == "M") & (F.col("diag_seq_num") != 1))
                                                | ((F.col("diag_seq_num") == 1) & (F.col("diagnosis_type") != "M"))),
                     "diag_seq_num", "diagnosis_type"))
add_rule("FD_MRDX_DIFFERS_FROM_DX", "fact_discharge", "error", "7.04" + EXTRA, "mrdx_code",
         "mrdx_code (well formed) is not the same code as the type M diagnosis in fact_diagnosis.",
         lambda: bad(FD_DX.filter((F.col("n_m") == 1) & F.col("mrdx_code").rlike(ICD10CA_RE) & (F.col("mrdx_code") != F.col("m_code"))),
                     "mrdx_code", "m_code"))
add_rule("FD_COMORBIDITY_MISMATCH", "fact_discharge", "error", "7.05" + EXTRA, "comorbidity_level",
         "comorbidity_level is not the number of type 1 and type 2 diagnoses (capped at 4).",
         lambda: bad(FD_DX.filter(F.col("comorbidity_level") != F.least(F.coalesce(F.col("n_type12"), F.lit(0)), F.lit(4))),
                     "comorbidity_level", "n_type12"))

# ---- SCU visits ----
add_rule("SCU_START_BEFORE_ADMIT", "fact_scu", "error", "7.06", "scu_admit_datetime",
         "SCU visit starts before admission.",
         lambda: bad(with_stay("fact_scu").filter(F.col("scu_admit_datetime") < F.col("stay_admit")), "scu_admit_datetime", "stay_admit"))
for _minor in (True, False):
    add_rule("SCU_END_AFTER_DISCHARGE" + ("_MINOR" if _minor else ""), "fact_scu", "warning" if _minor else "error", "7.07",
             "scu_discharge_datetime",
             f"SCU visit ends after discharge, by {'up to 24 hours' if _minor else 'more than 24 hours'}.",
             lambda m=_minor: by_gap(with_stay("fact_scu"), "gap_hours", hours_between("scu_discharge_datetime", "stay_discharge"),
                                     m, 24, "scu_discharge_datetime", "stay_discharge"))
add_rule("SCU_END_BEFORE_START", "fact_scu", "error", "7.08" + EXTRA, "scu_discharge_datetime", "SCU visit ends before it starts.",
         lambda: bad(S["fact_scu"].filter(F.col("scu_discharge_datetime") < F.col("scu_admit_datetime")),
                     "scu_admit_datetime", "scu_discharge_datetime"))

# ---- service transfers and ALC ----
add_rule("ST_BEFORE_ADMIT", "fact_service_transfer", "error", "7.10", "transfer_datetime",
         "Service transfer is before admission.",
         lambda: bad(with_stay("fact_service_transfer").filter(F.col("transfer_datetime") < F.col("stay_admit")),
                     "transfer_datetime", "stay_admit"))
for _minor in (True, False):
    add_rule("ST_AFTER_DISCHARGE" + ("_MINOR" if _minor else ""), "fact_service_transfer", "warning" if _minor else "error",
             "7.11", "transfer_datetime",
             f"Service transfer is after discharge, by {'up to 24 hours' if _minor else 'more than 24 hours'}.",
             lambda m=_minor: by_gap(with_stay("fact_service_transfer"), "gap_hours",
                                     hours_between("transfer_datetime", "stay_discharge"), m, 24,
                                     "transfer_datetime", "stay_discharge"))
add_rule("ST_OUT_OF_ORDER", "fact_service_transfer", "error", "7.12" + EXTRA, "transfer_datetime",
         "Transfer is earlier than the transfer with the previous sequence number.",
         lambda: bad(S["fact_service_transfer"].withColumn("previous_transfer", F.lag("transfer_datetime").over(_w_st))
                     .filter(F.col("transfer_datetime") < F.col("previous_transfer")), "transfer_datetime", "previous_transfer"))
add_rule("FD_NO_SERVICE_TRANSFER", "fact_discharge", "error", "7.13" + EXTRA, "abstract_id",
         "The abstract has no service transfer rows (not even its admitting service). After duplicates are removed.",
         lambda: FD.filter(F.col("abstract_id").isNotNull())
                   .join(S["fact_service_transfer"].select("abstract_id").dropna().distinct(), "abstract_id", "left_anti")
                   .withColumn("_bad", F.lit("service transfer rows=0")))
add_rule("FD_ALC_NO_TRANSFER", "fact_discharge", "error", "7.14", "alc_los_days",
         "alc_los_days is above 0 but there is no ALC (service 99) transfer.",
         lambda: bad(FD_ALC.filter((F.col("alc_los_days") > 0) & F.col("n_alc_rows").isNull()), "alc_los_days"))
add_rule("FD_ALC_TRANSFER_NO_DAYS", "fact_discharge", "error", "7.15" + EXTRA, "alc_los_days",
         "There is an ALC (service 99) transfer but alc_los_days is 0.",
         lambda: bad(FD_ALC.filter(F.col("n_alc_rows").isNotNull() & (F.col("alc_los_days") == 0)), "alc_los_days", "n_alc_rows"))
add_rule("FD_ALC_DAYS_MISMATCH", "fact_discharge", "error", "7.16", "alc_los_days",
         "alc_los_days differs by more than 1 from the days after the ALC (service 99) transfer.",
         lambda: bad(FD_ALC.filter(F.abs(F.col("alc_los_days") - F.col("alc_days_calc")) > 1), "alc_los_days", "alc_days_calc"))

# ---- interventions ----
_days_outside = (F.when(F.col("intervention_date") < F.col("stay_admit_date"), F.datediff("stay_admit_date", "intervention_date"))
                 .when(F.col("intervention_date") > F.col("stay_discharge_date"), F.datediff("intervention_date", "stay_discharge_date"))
                 .otherwise(F.lit(0)))
for _minor in (True, False):
    add_rule("INT_OUTSIDE_STAY" + ("_MINOR" if _minor else ""), "fact_intervention", "warning" if _minor else "error", "7.17",
             "intervention_date",
             f"Intervention date is outside the stay by {'1 day or less' if _minor else 'more than 1 day'}.",
             lambda m=_minor: by_gap(with_stay("fact_intervention"), "days_outside", _days_outside, m, 1,
                                     "intervention_date", "stay_admit_date", "stay_discharge_date"))

# ---- patient-level logic ----
def admitted_after_death():
    w = Window.partitionBy("patient_id").orderBy("discharge_datetime", "abstract_id")
    first_death = (FD.filter(F.col("discharge_disposition").isin(DEATH_CODES)
                             & F.col("patient_id").isNotNull() & F.col("discharge_datetime").isNotNull())
                   .withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1)
                   .select("patient_id", F.col("discharge_datetime").alias("death_discharge"),
                           F.col("abstract_id").alias("_related")))
    return bad(FD.join(first_death, "patient_id", "inner").filter(F.col("admit_datetime") > F.col("death_discharge")),
               "admit_datetime", "death_discharge")


def overlap_with_previous():
    w = Window.partitionBy("patient_id").orderBy("admit_datetime", "abstract_id")
    return (FD.dropna(subset=["patient_id", "admit_datetime", "discharge_datetime"])
            .withColumn("previous_discharge", F.lag("discharge_datetime").over(w))
            .withColumn("_related", F.lag("abstract_id").over(w)))


add_rule("FD_ADMIT_AFTER_DEATH", "fact_discharge", "error", "7.18", "admit_datetime",
         "Admitted after an earlier stay of the same patient ended in death (disposition 72, 73, 74 or 08). "
         "related_abstract_id is the death stay.", admitted_after_death)
for _minor in (True, False):
    add_rule("FD_OVERLAP_PREV_STAY" + ("_MINOR" if _minor else ""), "fact_discharge", "warning" if _minor else "error", "7.19",
             "admit_datetime",
             f"Admitted before the same patient's previous stay was discharged, overlap {'up to 24 hours' if _minor else 'more than 24 hours'}. "
             "related_abstract_id is the previous stay.",
             lambda m=_minor: by_gap(overlap_with_previous(), "overlap_hours",
                                     hours_between("previous_discharge", "admit_datetime"), m, 24,
                                     "admit_datetime", "previous_discharge"))

_is_newborn = (F.col("cmg_code") == "S28") | (F.col("admit_category") == "N") | (F.col("entry_code") == "N")
add_rule("FD_NEWBORN_AGE", "fact_discharge", "error", "7.20" + EXTRA, "age_at_admission",
         "Newborn abstract (CMG S28, admit category N or entry code N) with age above 0.",
         lambda: bad(FD.filter(_is_newborn & (F.col("age_at_admission") > 0)), "cmg_code", "admit_category", "entry_code", "age_at_admission"))


def sex_code_conflicts():
    def flags(df, code_col, f_re, m_re, extra_f=F.lit(False)):
        return df.select("abstract_id",
                         (F.coalesce(F.col(code_col).rlike(f_re), F.lit(False)) | extra_f).cast("int").alias("f"),
                         F.coalesce(F.col(code_col).rlike(m_re), F.lit(False)).cast("int").alias("m"))
    all_flags = (flags(S["fact_diagnosis"], "diagnosis_code", FEMALE_DX_RE, MALE_DX_RE)
                 .unionByName(flags(S["fact_intervention"], "cci_code", FEMALE_CCI_RE, MALE_CCI_RE))
                 .unionByName(flags(FD, "mrdx_code", FEMALE_DX_RE, MALE_DX_RE,
                                    F.coalesce(F.col("cmg_code").isin("S01", "S02"), F.lit(False))))
                 .filter(F.col("abstract_id").isNotNull())
                 .groupBy("abstract_id").agg(F.max("f").alias("f"), F.max("m").alias("m")))
    return bad(FDP.join(all_flags, "abstract_id", "inner")
               .filter(((F.col("pat_sex") == "M") & (F.col("f") == 1)) | ((F.col("pat_sex") == "F") & (F.col("m") == 1))),
               "pat_sex", "mrdx_code", "cmg_code")


add_rule("FD_SEX_CODE_CONFLICT", "fact_discharge", "error", "7.21" + EXTRA, "mrdx_code",
         "Sex-specific code on the other sex: obstetric (chapter O, Z37), uterine (D25), delivery CMG S01/S02, "
         "delivery or hysterectomy (5.MD, 1.RM) on a male; prostate (C61, 1.QT) on a female.", sex_code_conflicts)

# ---- print the rules list ----
print(f"{len(RULES)} rules: "
      f"{sum(r['action'] == 'removed' for r in RULES)} removal, "
      f"{sum(r['action'] == 'flagged' and r['severity'] == 'error' for r in RULES)} error, "
      f"{sum(r['action'] == 'flagged' and r['severity'] == 'warning' for r in RULES)} warning\n")
print(f"{'rule_id':<30} {'table':<22} {'severity':<8} {'action':<8} {'profiling':<26} description")
for r in RULES:
    print(f"{r['rule_id']:<30} {r['table_name']:<22} {r['severity']:<8} {r['action']:<8} {r['profile_check']:<26} {r['description']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Run the rules
# 
# **What:** runs every flag rule on the silver data and collects the problem rows as `dq_issues` rows (action `flagged`). Then prints how many issues each rule found.
# 
# **Why:** one place where every problem is found, so the flags (section 9) and the `dq_issues` table (section 10) always agree.
# 
# **Memory:** the issue list is materialized **once**, right here, with `checkpoint(eager=True)`, in batches of up to 15 rule results (one rule on one table is one result). One union of all the rules would be a very large query plan. Each batch prints a start and an end line with its first and last rule. The removed rows from sections 5 and 6 are materialized the same way. After that, the shared views the rules used (`FD`, `FDP`, `STAYS`, `DX`, `ALC`, cached in section 7) are freed.

# CELL ********************

ISSUE_BATCH_PARTS = 15    # rule results per batch (one rule on one table = one result)

flag_rules = [r for r in RULES if r["action"] == "flagged"]
issue_batches, pending, pending_rules = [], [], []


def checkpoint_batch():
    """Materialize the pending rule results as one batch of dq_issues rows (checkpoint files in the scratch folder, no table write)."""
    n = len(issue_batches) + 1
    progress(f"  batch {n}: start, {len(pending)} rule results, {pending_rules[0]} to {pending_rules[-1]}")
    issue_batches.append(union_all(pending).checkpoint(eager=True))
    progress(f"  batch {n}: done")
    pending.clear()
    pending_rules.clear()


progress(f"Run the rules: start, {len(flag_rules)} rules")
for r in flag_rules:
    out = r["build"]()
    parts = out.items() if isinstance(out, dict) else [(r["table_name"], out)]
    for table, df in parts:
        column_name = F.col("_col") if "_col" in df.columns else F.lit(r["column_name"])
        related = F.col("_related") if "_related" in df.columns else None
        pending.append(to_issues(df, table, r["rule_id"], r["severity"], "flagged", column_name, F.col("_bad"), related))
        if not pending_rules or pending_rules[-1] != r["rule_id"]:
            pending_rules.append(r["rule_id"])
        if len(pending) >= ISSUE_BATCH_PARTS:
            checkpoint_batch()
if pending:
    checkpoint_batch()

# The batches are materialized, so this union is a small plan
flagged_issues = union_all(issue_batches)

progress("  removed rows (sections 5 and 6): start")
removed_issues = union_all(removed_issue_parts).checkpoint(eager=True)
progress("  removed rows: done")

for df in (FD, FDP, STAYS, DX, ALC):    # used only by the rules
    df.unpersist()
progress(f"Run the rules: done, {len(issue_batches)} batches, rule caches freed\n")

counts = {(row["rule_id"], row["table_name"]): row["n"] for row in
          flagged_issues.groupBy("rule_id", "table_name").agg(F.count(F.lit(1)).alias("n")).collect()}
print(f"{'rule_id':<30} {'table':<24} {'severity':<8} {'issues':>9}")
for r in RULES:
    if r["action"] != "flagged":
        continue
    hits = sorted((t, n) for (rid, t), n in counts.items() if rid == r["rule_id"])
    if not hits:
        continue
    for t, n in hits:
        print(f"{r['rule_id']:<30} {t:<24} {r['severity']:<8} {n:>9,}")
zero = [r["rule_id"] for r in RULES if r["action"] == "flagged" and not any(rid == r["rule_id"] for rid, _ in counts)]
print(f"\nRules with no issues ({len(zero)}): {', '.join(zero)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Flags
# 
# **What:** adds two boolean columns to every silver table, at row level:
# - `dq_has_error`: the row has at least one error issue
# - `dq_has_warning`: the row has at least one warning issue
# 
# In `fact_discharge`, a stay also gets the flag when **any of its child rows** (diagnosis, intervention, SCU, service transfer) has that kind of issue. For example, a stay with an SCU visit that ends 3 days after discharge has `dq_has_error = true`.
# 
# Also adds `_silver_ts` (the time of this run, UTC) next to the 3 ingest columns. Columns keep the bronze names and order.
# 
# **Why:** gold can leave out stays with errors with one filter (`WHERE NOT dq_has_error`), without joining to `dq_issues`.
# 
# **Memory:** one table at a time. A silver table is not cached: it is the materialized cleaned table joined to its flags from the materialized issue list, which is cheap to recompute for the checks and the write. Each table's row count and flag counts come from one pass.

# CELL ********************

def flag_summary(issues, key):
    return issues.groupBy(key).agg(F.max((F.col("severity") == "error").cast("int")).alias("_e"),
                                   F.max((F.col("severity") == "warning").cast("int")).alias("_w"))


child_flags = (flag_summary(flagged_issues.filter(F.col("table_name").isin(CHILD_TABLES) & F.col("abstract_id").isNotNull()),
                            "abstract_id")
               .withColumnRenamed("_e", "_child_e").withColumnRenamed("_w", "_child_w"))

silver, silver_counts, flag_counts = {}, {}, {}
progress("Flags: start")
for t in COLUMNS:
    progress(f"  {t}: start")
    df = S[t].join(flag_summary(flagged_issues.filter(F.col("table_name") == t), "_row_id"), "_row_id", "left")
    has_error = F.coalesce(F.col("_e"), F.lit(0)) == 1
    has_warning = F.coalesce(F.col("_w"), F.lit(0)) == 1
    if t == "fact_discharge":
        df = df.join(child_flags, "abstract_id", "left")
        has_error = has_error | (F.coalesce(F.col("_child_e"), F.lit(0)) == 1)
        has_warning = has_warning | (F.coalesce(F.col("_child_w"), F.lit(0)) == 1)
    silver[t] = df.select("_row_id", *COLUMNS[t],
                          has_error.alias("dq_has_error"), has_warning.alias("dq_has_warning"),
                          *INGEST_COLS, F.lit(run_ts).alias("_silver_ts"))    # not cached
    r = silver[t].agg(F.count(F.lit(1)).alias("n"),
                      F.sum(F.col("dq_has_error").cast("int")).alias("e"),
                      F.sum(F.col("dq_has_warning").cast("int")).alias("w")).first()
    silver_counts[t] = r["n"]
    flag_counts[t] = (r["e"] or 0, r["w"] or 0)
    progress(f"  {t}: done, {silver_counts[t]:,} rows")
progress("Flags: done\n")

print(f"{'table':<24} {'silver rows':>11} {'with error':>11} {'with warning':>13}")
for t in COLUMNS:
    print(f"{t:<24} {silver_counts[t]:>11,} {flag_counts[t][0]:>11,} {flag_counts[t][1]:>13,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. dq_issues and dq_rules
# 
# **What:**
# - `dq_issues`: one row per problem, removed or flagged: `run_id`, `batch_id`, `table_name`, `rule_id`, `severity`, `action` (`removed` or `flagged`), `abstract_id`, `other_key` (for example `diag_seq_num=2`), `column_name`, `bad_value` (as text), `related_abstract_id` (the kept stay for duplicates, the earlier stay for overlaps and deaths) and `detected_ts`.
# - `dq_rules`: the rules list from section 7 (without the queries).
# 
# **Why:** every problem can be traced to its rule, row and value, and the rules table explains each `rule_id` in plain language, for the gold layer and for the Power BI data quality page later.

# CELL ********************

progress("dq_issues and dq_rules: start")
# Not cached: both parts are materialized (section 8), so this is cheap to recompute
dq_issues = (removed_issues.unionByName(flagged_issues)
             .withColumn("run_id", F.lit(run_id))
             .withColumn("detected_ts", F.lit(run_ts))
             .select("_row_id", "run_id", "batch_id", "table_name", "rule_id", "severity", "action", "abstract_id",
                     "other_key", "column_name", "bad_value", "related_abstract_id", "detected_ts"))

dq_rules = spark.createDataFrame(
    [(r["rule_id"], r["description"], r["table_name"], r["severity"], r["action"], r["profile_check"], r["column_name"])
     for r in RULES],
    "rule_id string, description string, table_name string, severity string, action string, "
    "profile_check string, column_name string")

issue_total = dq_issues.count()
by_action = {r["action"]: r["n"] for r in dq_issues.groupBy("action").agg(F.count(F.lit(1)).alias("n")).collect()}
print(f"dq_issues: {issue_total:,} rows (removed {by_action.get('removed', 0):,}, flagged {by_action.get('flagged', 0):,})")
print(f"dq_rules:  {dq_rules.count():,} rules")
progress("dq_issues and dq_rules: done")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 11. Checks (stop the run if wrong)
# 
# **What:** before anything is written, checks that:
# 1. **silver rows = bronze rows - removed rows**, for every table (removed rows counted from `dq_issues`).
# 2. **Every removed row is in `dq_issues`**, exactly once, and every `removed` issue is a row that is really gone.
# 3. **`abstract_id` is unique** in silver `fact_discharge`.
# 4. **No child row points to a missing abstract**: no child row points to a removed duplicate stay, and any child row whose `abstract_id` is not in silver `fact_discharge` must already be flagged by its `*_ORPHAN` rule (an orphan that was already in bronze is kept and flagged, as the rules ask; an orphan that cleaning created would be a bug).
# 
# If any check fails, the cell prints all results and then **stops the run**, so nothing is written. In write mode, section 12 also reads each table back after writing and stops if a row count differs.
# 
# Check 2 compares with the bronze row numbers saved in section 2 (the bronze cache is already freed). A progress line marks the start of each check and each table; the `[PASS]` or `[FAIL]` line marks its end.
# 
# **Why:** the run must account for every bronze row, and it must never write a silver layer whose numbers do not add up.


# CELL ********************

failures = []


def check(name, ok, detail=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        failures.append(name)


progress("Checks: start")
removed_issue_rows = dq_issues.filter(F.col("action") == "removed")
removed_by_table = {r["table_name"]: r["n"] for r in
                    removed_issue_rows.groupBy("table_name").agg(F.count(F.lit(1)).alias("n")).collect()}

progress("1. silver rows = bronze rows - removed rows")
for t in COLUMNS:
    b, rm, s = bronze_counts[t], removed_by_table.get(t, 0), silver_counts[t]
    check(f"{t}", s == b - rm, f"bronze {b:,} - removed {rm:,} = {b - rm:,}, silver {s:,}")

progress("2. every removed row is in dq_issues, exactly once")
for t in COLUMNS:
    progress(f"  {t}: start")
    gone = bronze_ids[t].join(silver[t].select("_row_id"), "_row_id", "left_anti")
    logged = removed_issue_rows.filter(F.col("table_name") == t).select("_row_id")
    not_logged = gone.join(logged, "_row_id", "left_anti").count()
    not_gone = logged.join(gone, "_row_id", "left_anti").count()
    logged_twice = logged.count() - logged.distinct().count()
    check(f"{t}", not_logged == 0 and not_gone == 0 and logged_twice == 0,
          f"removed but not logged {not_logged:,}, logged but still in silver {not_gone:,}, logged twice {logged_twice:,}")

progress("3. abstract_id is unique in silver fact_discharge")
dup_ids = silver["fact_discharge"].filter(F.col("abstract_id").isNotNull()).groupBy("abstract_id").count().filter(F.col("count") > 1).count()
check("fact_discharge.abstract_id unique", dup_ids == 0, f"abstract_ids on more than one row: {dup_ids:,}")

progress("4. no child row points to a missing abstract")
silver_ids = silver["fact_discharge"].select("abstract_id").dropna().distinct()
removed_ids_only = removed_stay_ids.select("abstract_id")
for t in CHILD_TABLES:
    progress(f"  {t}: start")
    orphan_rule = f"{t.upper().replace('FACT_', '')}_ORPHAN"
    child = silver[t].filter(F.col("abstract_id").isNotNull())
    to_removed = child.join(removed_ids_only, "abstract_id", "inner").count()
    missing = child.join(silver_ids, "abstract_id", "left_anti")
    flagged_orphans = flagged_issues.filter((F.col("table_name") == t) & (F.col("rule_id") == orphan_rule)).select("_row_id")
    unflagged = missing.join(flagged_orphans, "_row_id", "left_anti").count()
    check(f"{t}", to_removed == 0 and unflagged == 0,
          f"pointing to a removed stay {to_removed:,}, missing abstract not flagged {unflagged:,}, "
          f"flagged orphans kept {missing.count():,}")

progress("Checks: done")
if failures:
    raise AssertionError(f"{len(failures)} check(s) failed: {', '.join(failures)}. Nothing was written.")
print("\nAll checks passed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 12. Write to lh_silver
# 
# **What:** writes the 13 silver tables, `dq_issues` and `dq_rules` to `lh_silver.dbo` as Delta tables, in **overwrite** mode with `overwriteSchema`, so a rerun replaces each table (and its columns) instead of adding rows. Table names are the same as in bronze. The internal `_row_id` is dropped first.
# 
# Every write goes through `write_table`, which uses the write guard from section 1 and refuses any name outside lh_silver. With `preview_only = True`, it only prints what it would write.
# 
# After writing, each table is **read back** and its row count compared with what was written; the run stops if one differs.

# CELL ********************

def write_table(df, table):
    full_name = tgt_name(table)
    check_target(full_name)    # the write guard from section 1: only lh_silver tables
    if preview_only:
        print(f"  preview only, not written: {full_name}")
        return
    progress(f"  {full_name}: writing")
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name))
    progress(f"  {full_name}: written")


outputs = {**{t: silver[t].drop("_row_id") for t in COLUMNS},
           "dq_issues": dq_issues.drop("_row_id"),
           "dq_rules": dq_rules}
expected_rows = {**silver_counts, "dq_issues": issue_total, "dq_rules": len(RULES)}

progress("Write: start")
for t, df in outputs.items():
    write_table(df, t)
progress("Write: done")

if not preview_only:
    progress("Read back: start")
    mismatched = []
    for t in outputs:
        progress(f"  {tgt_name(t)}: start")
        n = spark.table(tgt_name(t)).count()
        ok = n == expected_rows[t]
        print(f"  [{'PASS' if ok else 'FAIL'}] {tgt_name(t)}: {n:,} rows (expected {expected_rows[t]:,})")
        if not ok:
            mismatched.append(t)
    progress("Read back: done")
    if mismatched:
        raise AssertionError(f"Row counts differ after writing: {', '.join(mismatched)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 13. Summary
# 
# Plain text to copy and paste into chat or the Phase 3 notes: rows per table (bronze, removed, silver), stays with errors and warnings, issue counts per rule and severity, and the safe fix totals.

# CELL ********************

progress("Summary: start")
stays = silver_counts["fact_discharge"]
fd_flags = silver["fact_discharge"].agg(
    F.sum(F.col("dq_has_error").cast("int")).alias("e"),
    F.sum(F.col("dq_has_warning").cast("int")).alias("w"),
    F.sum((F.col("dq_has_warning") & ~F.col("dq_has_error")).cast("int")).alias("w_only"),
    F.sum((~F.col("dq_has_error") & ~F.col("dq_has_warning")).cast("int")).alias("clean")).first()

per_rule = {(r["rule_id"], r["severity"], r["action"]): (r["n"], r["stays"]) for r in
            dq_issues.groupBy("rule_id", "severity", "action")
            .agg(F.count(F.lit(1)).alias("n"), F.countDistinct("abstract_id").alias("stays")).collect()}


def pct(n, d):
    return f"{100.0 * n / d:.2f}%" if d else "-"


lines = [f"nb_silver_clean | run_id {run_id} | {'PREVIEW (nothing written)' if preview_only else 'WRITTEN to ' + target_lakehouse + '.' + target_schema}",
         f"source {source_lakehouse}.{source_schema} | fiscal years {fy_start} to {fy_end}", "",
         "Rows per table",
         f"  {'table':<24} {'bronze':>9} {'removed':>8} {'silver':>9} {'with error':>11} {'with warning':>13}"]
for t in COLUMNS:
    lines.append(f"  {t:<24} {bronze_counts[t]:>9,} {removed_by_table.get(t, 0):>8,} {silver_counts[t]:>9,} "
                 f"{flag_counts[t][0]:>11,} {flag_counts[t][1]:>13,}")

lines += ["", f"Stays (silver fact_discharge): {stays:,}",
          f"  with errors (incl. child rows):  {fd_flags['e'] or 0:>7,} ({pct(fd_flags['e'] or 0, stays)})",
          f"  with warnings:                   {fd_flags['w'] or 0:>7,} ({pct(fd_flags['w'] or 0, stays)})",
          f"  warnings only (still in KPIs):   {fd_flags['w_only'] or 0:>7,} ({pct(fd_flags['w_only'] or 0, stays)})",
          f"  clean:                           {fd_flags['clean'] or 0:>7,} ({pct(fd_flags['clean'] or 0, stays)})",
          "", "Issues per rule (rules with at least one issue)",
          f"  {'rule_id':<30} {'severity':<8} {'action':<8} {'profiling':<26} {'issues':>8} {'abstracts':>10}"]
zero_rules = []
for r in RULES:
    key = (r["rule_id"], r["severity"], r["action"])
    if key in per_rule:
        n, n_stays = per_rule[key]
        lines.append(f"  {r['rule_id']:<30} {r['severity']:<8} {r['action']:<8} {r['profile_check']:<26} {n:>8,} {n_stays:>10,}")
    else:
        zero_rules.append(r["rule_id"])

sev = {}
for (rid, s, a), (n, _) in per_rule.items():
    sev[(s, a)] = sev.get((s, a), 0) + n
lines += ["", "Issues by severity and action: " + ", ".join(f"{s} {a} {n:,}" for (s, a), n in sorted(sev.items())),
          f"Total issues: {issue_total:,}",
          "", f"Rules with no issues ({len(zero_rules)}): {', '.join(zero_rules)}",
          "", "Safe fixes (values changed, not logged as issues): "
          + (", ".join(f"{fix} {n:,}" for fix, n in fix_totals.items()) or "none")]
progress("Summary: done\n")
print("\n".join(lines))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 14. Delete the checkpoint folder
# 
# **What:** deletes this run's scratch folder, `lh_silver` Files `_tmp/checkpoints/<run_id>` (all the checkpoint files), with `notebookutils.fs.rm(..., True)`. This runs in preview mode too. The path goes through the write guard first, then the cell checks that the folder is gone and stops the run if it is not.
# 
# **Why:** the checkpoints are only needed while the notebook runs. Everything that reads them (rules, flags, checks, write, summary) has finished by now.
# 
# If the run fails before this cell, the folder stays: the command to delete it is printed in section 1.

# CELL ********************

check_target(CHECKPOINT_DIR)
progress(f"Delete the checkpoint folder: start, {CHECKPOINT_DIR}")
if _nbu.fs.exists(CHECKPOINT_DIR):
    _nbu.fs.rm(CHECKPOINT_DIR, True)
if _nbu.fs.exists(CHECKPOINT_DIR):
    raise RuntimeError(f"The checkpoint folder is still there: {CHECKPOINT_DIR}. "
                       f'Delete it with notebookutils.fs.rm("{CHECKPOINT_DIR}", True)')
progress("Delete the checkpoint folder: done, folder deleted")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
