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
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_export_dq: export the data quality results for scoring
# 
# This notebook exports two small CSV files from **lh_silver**, so the silver cleaning can be scored on your computer against the answer key (`validation/score_silver_cleaning.py`):
# 
# | File | What is in it |
# |---|---|
# | `dq_issues.csv` | every row of `lh_silver.dbo.dq_issues` (removed and flagged rows, with rule, severity and `abstract_id`) |
# | `stay_flags.csv` | one row per stay in `lh_silver.dbo.fact_discharge`: `abstract_id`, `patient_id`, `institution_id`, `dq_has_error`, `dq_has_warning` |
# 
# **Safety**
# - **Read-only on tables**: it reads the two tables and writes no table.
# - It writes only the two CSV files, in `lh_silver` Files `exports/<run_id>/`. A guard refuses any other path.
# - The answer key is never used here. It stays on your computer.
# 
# Each file is one plain CSV file (not a Spark folder of part files): the data is small, so it goes through pandas and `notebookutils.fs.put`.

# MARKDOWN ********************

# ## 0. Parameters
# 
# - `silver_lakehouse`, `silver_schema`: where the silver tables are. Must be lh_silver.
# - `run_id`: leave empty to use the run in `dq_issues` (the table holds one run, because each silver run overwrites it). If you set it, it must match the run in the table, or the notebook stops.

# PARAMETERS CELL ********************

silver_lakehouse = "lh_silver"
silver_schema = "dbo"
run_id = ""    # empty: use the run_id found in dq_issues

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Setup
# 
# **What:** finds the full `abfss://` path of lh_silver's Files folder, the same way `nb_silver_clean` does: from the lakehouse and workspace IDs that `notebookutils.lakehouse.get("lh_silver")` returns (the workspace ID falls back to the runtime context). Prints the full names of the two tables it reads.
# 
# **Why:** a full path cannot point at the wrong lakehouse, whatever the notebook's default lakehouse is.

# CELL ********************

from pyspark.sql import functions as F

REQUIRED_LAKEHOUSE = "lh_silver"
if silver_lakehouse != REQUIRED_LAKEHOUSE:
    raise ValueError(f"silver_lakehouse is '{silver_lakehouse}': this notebook only exports from {REQUIRED_LAKEHOUSE}. Run stopped.")

_nbu = globals().get("notebookutils") or globals().get("mssparkutils")
if _nbu is None:
    raise RuntimeError("notebookutils is not available, so the lh_silver Files folder cannot be found. Run stopped.")
runtime_context = _nbu.runtime.context


def context_value(key):
    """A runtime context value as trimmed text; '' if missing, None or empty."""
    if runtime_context is None or not hasattr(runtime_context, "get"):
        return ""
    value = runtime_context.get(key)
    return "" if value is None else str(value).strip()


def info_value(info, key):
    """A field of a notebookutils.lakehouse.get result (a dict or an object), as trimmed text; '' if missing."""
    value = info.get(key) if hasattr(info, "get") else getattr(info, key, None)
    return "" if value is None else str(value).strip()


silver_info = _nbu.lakehouse.get(silver_lakehouse)
silver_lakehouse_id = info_value(silver_info, "id")
silver_workspace_id = info_value(silver_info, "workspaceId") or context_value("currentWorkspaceId")
silver_display_name = info_value(silver_info, "displayName")
if silver_display_name != silver_lakehouse or not silver_lakehouse_id or not silver_workspace_id:
    raise ValueError(f"notebookutils.lakehouse.get('{silver_lakehouse}') returned name '{silver_display_name}', "
                     f"id '{silver_lakehouse_id}', workspace '{silver_workspace_id}': cannot build the Files path. Run stopped.")
FILES_ROOT = f"abfss://{silver_workspace_id}@onelake.dfs.fabric.microsoft.com/{silver_lakehouse_id}/Files"


def table_name(t):
    return f"{silver_lakehouse}.{silver_schema}.{t}"


print(f"lh_silver Files folder: {FILES_ROOT}")
print("Read from (read-only):")
for t in ["dq_issues", "fact_discharge"]:
    print(f"  {table_name(t)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Read the two tables
# 
# **What:**
# - reads `dq_issues` (all columns) and `fact_discharge` (only `abstract_id`, `patient_id`, `institution_id`, `dq_has_error`, `dq_has_warning`)
# - finds the `run_id` in `dq_issues`: there must be exactly one
# - checks that both tables come from the **same silver run**: `dq_issues.detected_ts` and `fact_discharge._silver_ts` are both the run's time, so they must be the same single value. If not, it stops.
# - prints the row counts
# 
# Every value is turned into text before export, so ids stay whole numbers (no `100117.0`) and blanks stay blank.
# 
# **Why:** the score is only meaningful if the flags and the issues come from the same run.

# CELL ********************

issues = spark.table(table_name("dq_issues"))
stays = spark.table(table_name("fact_discharge"))

run_ids = [r["run_id"] for r in issues.select("run_id").distinct().collect()]
if len(run_ids) != 1:
    raise ValueError(f"dq_issues should hold exactly one run, found {len(run_ids)}: {run_ids}. Run stopped.")
if run_id and run_id != run_ids[0]:
    raise ValueError(f"run_id parameter is '{run_id}', but dq_issues holds run '{run_ids[0]}'. Run stopped.")
run_id = run_ids[0]

issue_ts = {r[0] for r in issues.select("detected_ts").distinct().collect()}
stay_ts = {r[0] for r in stays.select("_silver_ts").distinct().collect()}
if len(issue_ts) != 1 or issue_ts != stay_ts:
    raise ValueError(f"dq_issues (detected_ts {sorted(map(str, issue_ts))}) and fact_discharge (_silver_ts {sorted(map(str, stay_ts))}) "
                     "are not from the same silver run. Run stopped.")

ISSUE_COLS = ["run_id", "batch_id", "table_name", "rule_id", "severity", "action", "abstract_id",
              "other_key", "column_name", "bad_value", "related_abstract_id", "detected_ts"]
STAY_COLS = ["abstract_id", "patient_id", "institution_id", "dq_has_error", "dq_has_warning"]

issues_out = (issues.orderBy("table_name", "rule_id", F.col("abstract_id").asc_nulls_first(), "other_key", "column_name")
              .select(*[F.col(c).cast("string").alias(c) for c in ISSUE_COLS]))
stays_out = (stays.orderBy(F.col("abstract_id").asc_nulls_first())
             .select(*[F.col(c).cast("string").alias(c) for c in STAY_COLS]))

issue_counts = {(r["action"], r["severity"]): r["n"] for r in
                issues.groupBy("action", "severity").agg(F.count(F.lit(1)).alias("n")).collect()}
stay_stats = stays.agg(F.count(F.lit(1)).alias("n"),
                       F.sum(F.col("dq_has_error").cast("int")).alias("e"),
                       F.sum(F.col("dq_has_warning").cast("int")).alias("w")).first()

print(f"run_id: {run_id} (silver run time {next(iter(issue_ts))})")
print(f"\ndq_issues: {sum(issue_counts.values()):,} rows")
for (action, severity), n in sorted(issue_counts.items()):
    print(f"  {action:<8} {severity:<8} {n:>7,}")
print(f"\nfact_discharge: {stay_stats['n']:,} stays, {stay_stats['e'] or 0:,} with errors, {stay_stats['w'] or 0:,} with warnings")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Write the two CSV files
# 
# **What:** writes `dq_issues.csv` and `stay_flags.csv` to `lh_silver` Files `exports/<run_id>/`, overwriting files of the same name. Each table goes through pandas (`toPandas`) and is saved as one text file with `notebookutils.fs.put`. The first line holds the column names; blanks are empty fields.
# 
# A guard checks every path before writing: only files inside `exports/<run_id>/` are allowed.
# 
# **Why:** single files are easy to download from the lakehouse explorer, and plain CSV can be read by the scoring script with no extra libraries.

# CELL ********************

EXPORT_DIR = f"{FILES_ROOT}/exports/{run_id}"


def check_export_path(path):
    """The write guard: only files inside this run's export folder."""
    if not path.startswith(EXPORT_DIR + "/"):
        raise ValueError(f"Refusing to write {path}: only files inside {EXPORT_DIR} may be written.")


def write_csv(df, file_name):
    path = f"{EXPORT_DIR}/{file_name}"
    check_export_path(path)
    pdf = df.toPandas()
    _nbu.fs.put(path, pdf.to_csv(index=False), True)
    print(f"  written: {path} ({len(pdf):,} rows)")
    return path, len(pdf)


_nbu.fs.mkdirs(EXPORT_DIR)
print(f"Export folder: {EXPORT_DIR}")
exports = {"dq_issues.csv": write_csv(issues_out, "dq_issues.csv"),
           "stay_flags.csv": write_csv(stays_out, "stay_flags.csv")}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Read the files back
# 
# **What:** reads each CSV file back with Spark and checks that its row count matches what was written. Stops the run if a count differs. Then prints where to find the files.
# 
# **Why:** proves the files are complete before you download them.

# CELL ********************

mismatched = []
for file_name, (path, n_written) in exports.items():
    n_read = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
              .csv(path).count())
    ok = n_read == n_written
    print(f"  [{'PASS' if ok else 'FAIL'}] {file_name}: {n_read:,} rows read back (written {n_written:,})")
    if not ok:
        mismatched.append(file_name)
if mismatched:
    raise AssertionError(f"Row counts differ after writing: {', '.join(mismatched)}")

print(f"\nDone. In the lakehouse explorer: lh_silver > Files > exports > {run_id}")
for file_name, (path, _) in exports.items():
    print(f"  {path}")
print("Download both files into validation/silver_export/ in the project, then run validation/score_silver_cleaning.py.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
