# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d84e4c33-cc3e-4880-8a36-eaadefbcb515",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "126921aa-34d9-4e7f-ab3a-daca96be1870",
# META       "known_lakehouses": [
# META         {
# META           "id": "3fa5d3f0-e81f-4340-88f0-8e9c1663ac9b"
# META         },
# META         {
# META           "id": "d84e4c33-cc3e-4880-8a36-eaadefbcb515"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_gold_build: build the gold layer from silver
# 
# This notebook reads the silver tables from **lh_silver** and writes the gold tables to **lh_gold** (schema `dbo`): one main table, `fact_stay` (one row per stay), and 8 dimension tables ready for Power BI.
# 
# The design is `docs/gold_design.md` (approved, all decisions final). Every key performance indicator (KPI) rule comes from `docs/data_dictionary.md`.
# 
# **What it builds**
# 
# | Table | One row = |
# |---|---|
# | `fact_stay` | one inpatient stay with no error (`dq_has_error = false`); stays with warnings only are kept |
# | `dim_site`, `dim_cmg`, `dim_date`, `dim_disposition`, `dim_service`, `dim_age_group`, `dim_patient`, `dim_diagnosis` | one row per key |
# 
# **Final decisions it applies** (section 4 of the design)
# 
# | # | Rule |
# |---|---|
# | D1 | Long-stay outlier: acute length of stay (LOS) more than 3 times the stay's own expected length of stay (ELOS). |
# | D2 | Died = disposition group Died, plus code 08. Transfer out = group Transfer. Left against advice = group Left. |
# | D3 | Newborns (case mix group (CMG) S28) stay in `fact_stay` but are left out of the LOS / ELOS and Alternate Level of Care (ALC) numbers. |
# | D4 | A return stay with an error still counts as a readmission, unless the error is on patient, site, admit time or admit category. |
# | D5 | Readmission: admitted after the index discharge time, and admit date minus discharge date is 0 to 30 days. |
# | D6 | Index stays discharged after 2026-03-01 are left out of the readmission rate (`readmit_followup_complete = false`). |
# | D7 | A readmission can also be an index stay. The first qualifying urgent return counts, even if an elective stay came in between. |
# | D8 | The return can be for any condition (any CMG). |
# | D9 | Age groups: 0-17, 18-64, 65-74, 75-84, 85+. |
# | D10 | `fact_stay` keeps warnings: 59,484 rows expected from the silver run of Dec 12. |
# 
# **Safety**
# - It only **reads** from lh_silver: every table name is built by one function that uses lh_silver, and the run stops at the start if the source is not lh_silver.
# - It only **writes** to lh_gold: every write goes through one guard that refuses any table outside `lh_gold.dbo`, and the run stops at the start if the target is not lh_gold.
# - `preview_only = True` (the default) runs every step and prints every count and the headline numbers, but **writes no tables**.
# - Error stays are found with the **silver flags only** (`dq_has_error`, and `dq_issues` for which field an error is on). The answer key in `validation/` is never used.
# - The checks at the end stop the run **before anything is written** if the numbers do not add up.
# 
# **Keeping Spark light:** gold is small (about 60,000 stays), so there is no checkpoint folder. The silver stays are cached once, the finished `fact_stay` is cached once, and both caches are freed at the end.
# 
# **Before you run it**
# - Create the lakehouse **lh_gold** (with schemas, like lh_silver) if it does not exist yet.
# - Default lakehouse: **lh_gold**. Also add **lh_silver** to the notebook.
# - Run it once with `preview_only = True`, read the counts, then set it to `False` and run again.


# MARKDOWN ********************

# ## 0. Parameters
# 
# This is the notebook's **parameters cell** (tagged `parameters`), so a pipeline can pass values later.
# - `source_lakehouse`, `source_schema`: where the silver tables are read from. Must be lh_silver.
# - `target_lakehouse`, `target_schema`: where gold is written. Must be lh_gold.
# - `preview_only`: `True` = run everything and print the results, write nothing. `False` = write the tables.
# - `fy_end`: the last discharge date in the data (end of FY2025-26).
# - `readmit_window_days`: the readmission window (30 days).
# - `expected_fact_stay_rows`: the row count `fact_stay` must have (D10). The end checks stop the run if it differs. Change it only when silver is rebuilt from new data.

# PARAMETERS CELL ********************

source_lakehouse = "lh_silver"
source_schema = "dbo"
target_lakehouse = "lh_gold"
target_schema = "dbo"
preview_only = False                 # True: run every step, print results, write nothing
fy_end = "2026-03-31"               # last day of FY2025-26 (last discharge date in the data)
readmit_window_days = 30            # 30-day readmission window
expected_fact_stay_rows = 59484     # D10: silver stays with dq_has_error = false (59,327 clean + 157 warning only)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Setup and safety checks
# 
# **What:**
# - Stops the run if the source is not lh_silver, if the target is not lh_gold, or if they are the same.
# - Reads the default lakehouse from the Fabric runtime context (`notebookutils.runtime.context`).
#   - If a default lakehouse **is** set and it is not lh_gold, the run stops.
#   - If the name is missing or empty, it prints a warning and goes on (Fabric can return an empty name even when the default is pinned). This is safe: every read and write uses full table names, and the write guard only allows lh_gold.
# - Defines the **write guard**, `check_target(...)`: it allows only `lh_gold.dbo` tables and stops the run for anything else.
# - Defines `progress(...)`, which prints a line with the time (UTC) and the time since this cell ran, like silver.
# - Sets the rule constants from the design: disposition groups (D2), age groups (D9), the fields a readmission match uses (D4) and the follow-up cut-off date (D6).
# - Prints the **full name of every table** read and written.
# 
# **Why:** full names (`lakehouse.schema.table`) make it impossible to read or write the wrong lakehouse by accident.


# CELL ********************

from datetime import date, datetime, timedelta, timezone
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

REQUIRED_SOURCE = "lh_silver"
REQUIRED_TARGET = "lh_gold"
if source_lakehouse != REQUIRED_SOURCE:
    raise ValueError(f"source_lakehouse is '{source_lakehouse}': this notebook only reads {REQUIRED_SOURCE}. Run stopped.")
if target_lakehouse != REQUIRED_TARGET:
    raise ValueError(f"target_lakehouse is '{target_lakehouse}': this notebook only writes to {REQUIRED_TARGET}. Run stopped.")
if source_lakehouse == target_lakehouse:
    raise ValueError("source_lakehouse and target_lakehouse are the same. Run stopped.")

# Default lakehouse, from the Fabric runtime context (notebookutils first, mssparkutils as a fallback)
_nbu = globals().get("notebookutils") or globals().get("mssparkutils")
runtime_context = _nbu.runtime.context if _nbu is not None else None


def context_value(key):
    # A context value as trimmed text; '' if the key is missing, None or empty.
    if runtime_context is None or not hasattr(runtime_context, "get"):
        return ""
    value = runtime_context.get(key)
    return "" if value is None else str(value).strip()


default_lakehouse = context_value("defaultLakehouseName")
if not default_lakehouse:
    print(f"WARNING: the runtime context gives no default lakehouse name (defaultLakehouseId: "
          f"{context_value('defaultLakehouseId') or 'missing or empty'}).")
    print(f"         Continuing: every read and write uses full table names, and the write guard only allows {REQUIRED_TARGET}.")
elif default_lakehouse != REQUIRED_TARGET:
    raise ValueError(f"The default lakehouse is '{default_lakehouse}', expected {REQUIRED_TARGET}. Run stopped.")
else:
    print(f"Default lakehouse is {REQUIRED_TARGET}: OK")


def src_name(t):
    return f"{source_lakehouse}.{source_schema}.{t}"


def tgt_name(t):
    return f"{target_lakehouse}.{target_schema}.{t}"


def check_target(name):
    # The write guard: only lh_gold.dbo tables. Anything else stops the run.
    if not name.startswith(f"{REQUIRED_TARGET}.{target_schema}.") or name.count(".") != 2:
        raise ValueError(f"Refusing to write {name}: only {REQUIRED_TARGET}.{target_schema} tables may be written.")


_run_start = time.monotonic()


def progress(message):
    # A timestamped progress line: if the run crashes, the last one shows the step that was running.
    elapsed = int(time.monotonic() - _run_start)
    print(f"[{datetime.now(timezone.utc):%H:%M:%S} UTC | +{elapsed // 60:02d}:{elapsed % 60:02d}] {message}", flush=True)


run_ts = datetime.now(timezone.utc).replace(microsecond=0)

# ---- rule constants from docs/gold_design.md (final decisions) ----
DIED_GROUPS, DIED_EXTRA_CODES = ["Died"], ["08"]      # D2: group Died (72, 73, 74) plus 08 cadaveric donor
TRANSFER_GROUPS = ["Transfer"]                        # D2: 10, 20
LEFT_GROUPS = ["Left"]                                # D2: 61, 62
NEWBORN_CMG = "S28"                                   # D3
LONG_STAY_FACTOR = 3                                  # D1: acute LOS > 3 x ELOS
AGE_GROUPS = [("0-17", 0, 17, 1), ("18-64", 18, 64, 2), ("65-74", 65, 74, 3),
              ("75-84", 75, 84, 4), ("85+", 85, 120, 5)]    # D9: label, min age, max age, sort order
# D4: fields a readmission match uses. A return stay with an error on one of them is not used as a return.
MATCH_COLUMNS = ["patient_id", "institution_id", "admit_datetime", "admit_category"]
# D4: rules whose dq_issues column is another field, but that mean the admit time cannot be trusted
MATCH_RULES = ["FD_DISCHARGE_BEFORE_ADMIT"]
FOLLOWUP_CUTOFF = date.fromisoformat(fy_end) - timedelta(days=readmit_window_days)    # D6: 2026-03-01

SILVER_TABLES = ["fact_discharge", "dim_institution", "dim_cmg", "dim_date", "dim_disposition",
                 "dim_service", "dim_patient", "dim_diagnosis", "dq_issues"]
GOLD_DIMS = ["dim_site", "dim_cmg", "dim_date", "dim_disposition", "dim_service",
             "dim_age_group", "dim_patient", "dim_diagnosis"]
OUTPUT_TABLES = ["fact_stay"] + GOLD_DIMS

print(f"mode:               {'PREVIEW ONLY (no tables are written)' if preview_only else 'WRITE'}")
print(f"follow-up cut-off:  index stays discharged on or before {FOLLOWUP_CUTOFF} count in the readmission rate (D6)")
print(f"\nRead from ({len(SILVER_TABLES)} tables):")
for t in SILVER_TABLES:
    print(f"  {src_name(t)}")
print(f"\nWrite to ({len(OUTPUT_TABLES)} tables, overwrite):")
for t in OUTPUT_TABLES:
    check_target(tgt_name(t))
    print(f"  {tgt_name(t)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Read the silver tables
# 
# **What:** reads the 9 silver tables gold needs with their full names, and stops the run if a table or a column gold uses is missing. Prints the row count of each table, and the stays with and without errors.
# 
# **Why:** every later step uses these columns, so a missing one should stop the run here, with a clear message, and not halfway through.
# 
# **Memory:** silver `fact_discharge` is cached, because the readmission step and `fact_stay` both read it. The cache is freed in section 9.

# CELL ********************

NEEDED = {
    "fact_discharge": ["abstract_id", "patient_id", "institution_id", "admit_datetime", "admit_category", "entry_code",
                       "discharge_datetime", "discharge_disposition", "mrp_service_id", "mrdx_code", "cmg_code",
                       "comorbidity_level", "riw", "elos_days", "total_los_days", "acute_los_days", "alc_los_days",
                       "age_at_admission", "dq_has_error", "dq_has_warning"],
    "dim_institution": ["institution_id", "institution_code", "institution_name", "network_name", "setting",
                        "oh_region", "peer_group", "staffed_beds", "dq_has_error"],
    "dim_cmg": ["cmg_code", "cmg_description", "case_group", "typical_elos_days", "typical_riw",
                "hig_readmission_selected", "dq_has_error"],
    "dim_date": ["date_key", "date", "calendar_year", "month_num", "month_name", "fiscal_year", "fiscal_period",
                 "fiscal_quarter", "weekday_name", "is_weekend", "is_stat_holiday", "dq_has_error"],
    "dim_disposition": ["disposition_code", "disposition_description", "disposition_group", "dq_has_error"],
    "dim_service": ["service_id", "service_name", "service_group", "dq_has_error"],
    "dim_patient": ["patient_id", "sex", "postal_fsa", "income_quintile", "dq_has_error"],
    "dim_diagnosis": ["diagnosis_code", "diagnosis_description", "icd_chapter", "dq_has_error"],
    "dq_issues": ["table_name", "rule_id", "severity", "action", "abstract_id", "column_name"],
}

silver, silver_counts = {}, {}
progress("Read silver: start")
for t, cols in NEEDED.items():
    df = spark.table(src_name(t))
    absent = [c for c in cols if c not in df.columns]
    if absent:
        raise ValueError(f"{src_name(t)} is missing columns: {', '.join(absent)}. Run stopped.")
    silver[t] = df
progress("Read silver: done")

silver["fact_discharge"] = silver["fact_discharge"].cache()
for t in NEEDED:
    silver_counts[t] = silver[t].count()
    print(f"  {src_name(t):<36} {silver_counts[t]:>9,} rows")

fd_flags = silver["fact_discharge"].agg(
    F.sum(F.col("dq_has_error").cast("int")).alias("e"),
    F.sum((~F.col("dq_has_error")).cast("int")).alias("no_e"),
    F.sum((~F.col("dq_has_error") & F.col("dq_has_warning")).cast("int")).alias("w_only")).first()
silver_no_error = fd_flags["no_e"] or 0
print(f"\nSilver stays: {silver_counts['fact_discharge']:,}")
print(f"  with errors (left out of fact_stay):       {fd_flags['e'] or 0:>7,}")
print(f"  without errors (go to fact_stay):          {silver_no_error:>7,}")
print(f"    of which with warnings only (kept):      {fd_flags['w_only'] or 0:>7,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Dimension tables
# 
# **What:** builds the 8 gold dimension tables from silver. Each one keeps only rows with `dq_has_error = false` (the silver run had none with errors) and drops the silver flags and ingest columns.
# 
# | Gold table | From silver | Changes |
# |---|---|---|
# | `dim_site` | `dim_institution` | renamed (one row per hospital site) |
# | `dim_cmg` | `dim_cmg` | `hig_readmission_selected` (Y/N) becomes `is_hig_selected` (true/false) |
# | `dim_date` | `dim_date` | adds `fiscal_year_quarter` (for example "FY2024-25 Q1") and `fiscal_year_quarter_sort` (for example 20241) |
# | `dim_disposition` | `dim_disposition` | none |
# | `dim_service` | `dim_service` | none (99 = ALC) |
# | `dim_age_group` | new | the 5 age groups of D9, with `age_min`, `age_max` and `sort_order` |
# | `dim_patient` | `dim_patient` | keeps only `patient_id`, `sex`, `postal_fsa`, `income_quintile`. The health card hash and the birth date are left out: the report does not need them (privacy). |
# | `dim_diagnosis` | `dim_diagnosis` | none (labels for the most responsible diagnosis (MRDx)) |
# 
# It prints how many rows each dimension dropped for errors.
# 
# **Why:** Power BI needs one clean row per key for each dimension. The end checks confirm the keys are unique.


# CELL ********************

def clean_dim(t, cols):
    df = silver[t]
    dropped = df.filter(F.col("dq_has_error")).count()
    return df.filter(~F.col("dq_has_error")).select(*cols), dropped


_fy_label = F.concat(F.col("fiscal_year"), F.lit(" "), F.col("fiscal_quarter"))
_fy_sort = (F.substring("fiscal_year", 3, 4).cast("int") * 10 + F.substring("fiscal_quarter", 2, 1).cast("int"))

DIM_SPECS = {
    "dim_site": ("dim_institution", ["institution_id", "institution_code", "institution_name", "network_name",
                                     "setting", "oh_region", "peer_group", "staffed_beds"]),
    "dim_cmg": ("dim_cmg", ["cmg_code", "cmg_description", "case_group", "typical_elos_days", "typical_riw",
                            (F.col("hig_readmission_selected") == "Y").alias("is_hig_selected")]),
    "dim_date": ("dim_date", ["date_key", "date", "calendar_year", "month_num", "month_name", "fiscal_year",
                              "fiscal_period", "fiscal_quarter", _fy_label.alias("fiscal_year_quarter"),
                              _fy_sort.alias("fiscal_year_quarter_sort"), "weekday_name", "is_weekend",
                              "is_stat_holiday"]),
    "dim_disposition": ("dim_disposition", ["disposition_code", "disposition_description", "disposition_group"]),
    "dim_service": ("dim_service", ["service_id", "service_name", "service_group"]),
    "dim_patient": ("dim_patient", ["patient_id", "sex", "postal_fsa", "income_quintile"]),
    "dim_diagnosis": ("dim_diagnosis", ["diagnosis_code", "diagnosis_description", "icd_chapter"]),
}

gold = {}
progress("Dimensions: start")
for g, (t, cols) in DIM_SPECS.items():
    gold[g], dropped = clean_dim(t, cols)
    print(f"  {g:<16} from {src_name(t):<30} dropped for errors: {dropped:,}")
gold["dim_age_group"] = spark.createDataFrame(
    AGE_GROUPS, "age_group string, age_min int, age_max int, sort_order int")
print(f"  {'dim_age_group':<16} built here, {len(AGE_GROUPS)} age groups (D9)")
progress("Dimensions: done")

# Lookups used to build fact_stay
DD = gold["dim_date"].select(F.col("date").alias("_dd_date"), "fiscal_year", "fiscal_quarter", "fiscal_year_quarter")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Stay attributes (all silver stays)
# 
# **What:** adds the attributes every stay needs, to **all** silver stays (with and without errors), from the stay itself and the dimensions:
# - site code (`dim_site`), case group and the Health Based Allocation Model (HBAM) Inpatient Grouper (HIG) flag (`dim_cmg`), disposition group (`dim_disposition`), sex and income quintile (`dim_patient`)
# - fiscal year and quarter of the **discharge** date (`dim_date`), and the admit and discharge date keys (yyyyMMdd)
# - `age_group` (D9)
# - the disposition flags `is_died`, `is_transfer_out`, `is_left_against_advice` (D2) and `is_newborn` (D3)
# - `los_minus_elos_days` = acute LOS minus the stay's own ELOS, `has_alc` = ALC days above 0, `is_long_stay_outlier` (D1) and `is_typical_case` (section 2.1 of the design)
# 
# | Flag | Rule |
# |---|---|
# | `is_long_stay_outlier` | `acute_los_days > 3 * elos_days` |
# | `is_typical_case` | not died, not transferred out, not left against advice, not a long-stay outlier |
# 
# All joins are **left** joins, so no stay is lost here. A stay whose code is missing from a dimension gets a blank label; the end checks catch that for `fact_stay`.
# 
# **Why:** the readmission step (section 5) needs the HIG flag and the disposition flags for every stay, and `fact_stay` (section 6) needs all of them.


# CELL ********************

progress("Stay attributes: start")
_site = gold["dim_site"].select("institution_id", "institution_code")
_cmg = gold["dim_cmg"].select("cmg_code", "case_group", "is_hig_selected")
_disp = gold["dim_disposition"].select(F.col("disposition_code").alias("discharge_disposition"), "disposition_group")
_pat = gold["dim_patient"].select("patient_id", "sex", "income_quintile")

_age = F.col("age_at_admission")
age_group_expr = F.lit(None).cast("string")
for label, lo, hi, _ in reversed(AGE_GROUPS):
    age_group_expr = F.when(_age.between(lo, hi), F.lit(label)).otherwise(age_group_expr)

_group = F.col("disposition_group")
is_died = F.coalesce(_group.isin(DIED_GROUPS) | F.col("discharge_disposition").isin(DIED_EXTRA_CODES), F.lit(False))
is_transfer = F.coalesce(_group.isin(TRANSFER_GROUPS), F.lit(False))
is_left = F.coalesce(_group.isin(LEFT_GROUPS), F.lit(False))
is_long = F.coalesce(F.col("acute_los_days") > LONG_STAY_FACTOR * F.col("elos_days"), F.lit(False))

stays_all = (silver["fact_discharge"]
             .withColumn("admit_date", F.to_date("admit_datetime"))
             .withColumn("discharge_date", F.to_date("discharge_datetime"))
             .join(_site, "institution_id", "left")
             .join(_cmg, "cmg_code", "left")
             .join(_disp, "discharge_disposition", "left")
             .join(_pat, "patient_id", "left")
             .join(DD, F.col("discharge_date") == F.col("_dd_date"), "left").drop("_dd_date")
             .withColumn("admit_date_key", F.date_format("admit_date", "yyyyMMdd").cast("int"))
             .withColumn("discharge_date_key", F.date_format("discharge_date", "yyyyMMdd").cast("int"))
             .withColumn("is_hig_selected", F.coalesce(F.col("is_hig_selected"), F.lit(False)))
             .withColumn("age_group", age_group_expr)
             .withColumn("los_minus_elos_days", (F.col("acute_los_days") - F.col("elos_days")).cast("decimal(8,2)"))
             .withColumn("has_alc", F.coalesce(F.col("alc_los_days") > 0, F.lit(False)))
             .withColumn("is_newborn", F.coalesce(F.col("cmg_code") == NEWBORN_CMG, F.lit(False)))
             .withColumn("is_died", is_died)
             .withColumn("is_transfer_out", is_transfer)
             .withColumn("is_left_against_advice", is_left)
             .withColumn("is_long_stay_outlier", is_long)
             .withColumn("is_typical_case", ~(is_died | is_transfer | is_left | is_long))
             .withColumn("readmit_followup_complete",
                         F.coalesce(F.col("discharge_date") <= F.lit(FOLLOWUP_CUTOFF), F.lit(False))))
progress("Stay attributes: done")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Readmission flags (from all silver stays)
# 
# This step uses **all** silver stays, before `fact_stay` is filtered, because a return stay with an error can still count (D4).
# 
# **Step 1: return stays that cannot be trusted (D4).** From silver `dq_issues`: stays with a flagged **error** on `fact_discharge` whose column is a field the match uses (`patient_id`, `institution_id`, `admit_datetime`, `admit_category`), or whose rule means the admit time is wrong (`FD_DISCHARGE_BEFORE_ADMIT`). These are never used as returns. Errors on other fields (for example an invalid diagnosis code) or on child rows do not stop a stay from counting as a return. The cell prints how many stays each rule takes out.
# 
# **Step 2: index stays (the first stay).** All must be true:
# 1. no error (`dq_has_error = false`)
# 2. HIG selected condition (`dim_cmg.hig_readmission_selected = Y`)
# 3. not died (D2)
# 4. not transferred out (D2)
# 
# **Step 3: return stays.** Any silver stay, with or without an error, that is not in step 1, has a patient, site and admit time, and is **urgent** (`admit_category = 'U'`). Any condition counts (D8).
# 
# **Step 4: match.** An index stay and a return stay match when they have the **same patient** and the **same site**, the return is admitted **after** the index discharge time, and its admit date is **0 to 30 days** after the index discharge date (D5).
# 
# **Step 5: keep one.**
# - For each index stay, the **first** matching return by admit time (then lowest `abstract_id`) is its readmission (D7). This gives `has_readmission_30d`, `readmission_abstract_id` and `days_to_readmission`.
# - A return stay can be the first return of two index stays (for example an elective HIG stay in between). It is linked to the **latest** of them (closest discharge before the return). This gives `is_readmission_30d` and `readmission_of_abstract_id`.
# - A readmission can itself be an index stay (D7).
# 
# **Note:** `readmission_abstract_id` can point to a return stay with an error, which is not in `fact_stay`. That is expected under D4, so it is not a key checked against `fact_stay`.
# 
# `readmit_followup_complete` (D6) is set for every stay in section 4 (discharged on or before the cut-off). The rate uses only index stays where it is true.


# CELL ********************

progress("Readmissions: start")

# Step 1: return stays with an error on a field the match uses (D4), from silver dq_issues only
unsafe_issues = (silver["dq_issues"]
                 .filter((F.col("table_name") == "fact_discharge") & (F.col("severity") == "error")
                         & (F.col("action") == "flagged") & F.col("abstract_id").isNotNull()
                         & (F.col("column_name").isin(MATCH_COLUMNS) | F.col("rule_id").isin(MATCH_RULES))))
unsafe_ids = unsafe_issues.select("abstract_id").distinct()
print("Stays not used as returns (D4), by rule:")
_unsafe_rows = unsafe_issues.groupBy("rule_id", "column_name").agg(F.countDistinct("abstract_id").alias("n")).collect()
for r in sorted(_unsafe_rows, key=lambda r: r["rule_id"]):
    print(f"  {r['rule_id']:<30} {r['column_name']:<20} {r['n']:>6,}")
if not _unsafe_rows:
    print("  none")
n_unsafe = unsafe_ids.count()
print(f"  total stays: {n_unsafe:,}")

# Step 2: index stays
index_stays = (stays_all
               .filter(~F.col("dq_has_error") & F.col("is_hig_selected") & ~F.col("is_died") & ~F.col("is_transfer_out"))
               .select(F.col("abstract_id").alias("i_abstract_id"), "patient_id", "institution_id",
                       F.col("discharge_datetime").alias("i_discharge_datetime"),
                       F.col("discharge_date").alias("i_discharge_date")))

# Step 3: return stays
returns = (stays_all
           .filter(F.col("abstract_id").isNotNull() & F.col("patient_id").isNotNull()
                   & F.col("institution_id").isNotNull() & F.col("admit_datetime").isNotNull()
                   & (F.col("admit_category") == "U"))
           .join(unsafe_ids, "abstract_id", "left_anti")
           .select(F.col("abstract_id").alias("r_abstract_id"), "patient_id", "institution_id",
                   F.col("admit_datetime").alias("r_admit_datetime"), F.col("admit_date").alias("r_admit_date"),
                   F.col("dq_has_error").alias("r_has_error")))

# Step 4: match (same patient, same site, admitted after discharge, 0 to 30 days by date)
pairs = (index_stays.join(returns, ["patient_id", "institution_id"], "inner")
         .filter((F.col("r_abstract_id") != F.col("i_abstract_id"))
                 & (F.col("r_admit_datetime") > F.col("i_discharge_datetime"))
                 & (F.datediff("r_admit_date", "i_discharge_date").between(0, readmit_window_days))))

# Step 5a: first return per index stay
_w_first = Window.partitionBy("i_abstract_id").orderBy("r_admit_datetime", "r_abstract_id")
first_pairs = (pairs.withColumn("_rn", F.row_number().over(_w_first)).filter(F.col("_rn") == 1)
               .withColumn("days_to_readmission", F.datediff("r_admit_date", "i_discharge_date"))
               .cache())
index_result = first_pairs.select(F.col("i_abstract_id").alias("abstract_id"),
                                  F.col("r_abstract_id").alias("readmission_abstract_id"),
                                  "days_to_readmission", "r_has_error")

# Step 5b: each return stay linked to the latest index stay it is the first return of
_w_return = Window.partitionBy("r_abstract_id").orderBy(F.col("i_discharge_datetime").desc(), F.col("i_abstract_id").desc())
return_result = (first_pairs.withColumn("_rn", F.row_number().over(_w_return)).filter(F.col("_rn") == 1)
                 .select(F.col("r_abstract_id").alias("abstract_id"),
                         F.col("i_abstract_id").alias("readmission_of_abstract_id")))
index_ids = index_stays.select(F.col("i_abstract_id").alias("abstract_id")).withColumn("is_readmit_index", F.lit(True))

n_index = index_stays.count()
n_readmitted = first_pairs.count()
n_readmit_error = first_pairs.filter(F.col("r_has_error")).count()
n_return_stays = return_result.count()
print(f"\nIndex stays (first stays):                       {n_index:>7,}")
print(f"Index stays with a 30-day readmission:           {n_readmitted:>7,}")
print(f"  of which the return stay has an error (D4):    {n_readmit_error:>7,}")
print(f"Distinct return stays used as readmissions:      {n_return_stays:>7,}")
progress("Readmissions: done")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. fact_stay
# 
# **What:** keeps only the silver stays with **`dq_has_error = false`** (warnings kept, D10), adds the readmission flags from section 5, and puts the columns in the order of the design (section 1.1):
# - keys and labels: ids, site code, admit and discharge times and date keys, fiscal year and quarter, admit category, entry code, service, MRDx, CMG, case group, HIG flag, comorbidity level, resource intensity weight (RIW), age, age group, sex, income quintile, disposition and its group, `dq_has_warning`
# - LOS and ALC: acute LOS, ELOS, LOS minus ELOS, ALC days, total LOS (total bed days), `has_alc`, the newborn and disposition flags, `is_long_stay_outlier`, `is_typical_case`
# - readmission: `is_readmit_index`, `readmit_followup_complete`, `has_readmission_30d`, `readmission_abstract_id`, `days_to_readmission`, `is_readmission_30d`, `readmission_of_abstract_id`
# - `_gold_ts`: the time of this run (UTC)
# 
# **Why:** one row per clean stay with everything the report needs, so the Warehouse views and Power BI need only simple sums and counts.
# 
# **Memory:** `fact_stay` is cached here; the checks, the write and the headline numbers all read it.


# CELL ********************

FACT_COLUMNS = [
    # keys and labels
    "abstract_id", "patient_id", "institution_id", "institution_code", "admit_datetime", "discharge_datetime",
    "admit_date_key", "discharge_date_key", "fiscal_year", "fiscal_quarter", "fiscal_year_quarter",
    "admit_category", "entry_code", "mrp_service_id", "mrdx_code", "cmg_code", "case_group", "is_hig_selected",
    "comorbidity_level", "riw", "age_at_admission", "age_group", "sex", "income_quintile",
    "discharge_disposition", "disposition_group", "dq_has_warning",
    # LOS and ALC
    "acute_los_days", "elos_days", "los_minus_elos_days", "alc_los_days", "total_los_days", "has_alc",
    "is_newborn", "is_died", "is_transfer_out", "is_left_against_advice", "is_long_stay_outlier", "is_typical_case",
    # readmission
    "is_readmit_index", "readmit_followup_complete", "has_readmission_30d", "readmission_abstract_id",
    "days_to_readmission", "is_readmission_30d", "readmission_of_abstract_id",
]

progress("fact_stay: start")
fact_stay = (stays_all.filter(~F.col("dq_has_error"))
             .join(index_ids, "abstract_id", "left")
             .join(index_result.drop("r_has_error"), "abstract_id", "left")
             .join(return_result, "abstract_id", "left")
             .withColumn("is_readmit_index", F.coalesce(F.col("is_readmit_index"), F.lit(False)))
             .withColumn("has_readmission_30d", F.col("readmission_abstract_id").isNotNull())
             .withColumn("is_readmission_30d", F.col("readmission_of_abstract_id").isNotNull())
             .select(*FACT_COLUMNS, F.lit(run_ts).alias("_gold_ts"))
             .cache())
fact_rows = fact_stay.count()
gold["fact_stay"] = fact_stay
progress(f"fact_stay: done, {fact_rows:,} rows")

print("\nExample: 3 index stays with a readmission")
(fact_stay.filter(F.col("has_readmission_30d"))
 .select("abstract_id", "patient_id", "institution_code", "cmg_code", "discharge_datetime",
         "readmission_abstract_id", "days_to_readmission")
 .orderBy("abstract_id").show(3, truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Checks (stop the run if wrong)
# 
# **What:** before anything is written, checks that:
# 1. **`fact_stay` has 59,484 rows** (`expected_fact_stay_rows`, D10), the same as the silver stays with `dq_has_error = false`.
# 2. **`abstract_id` is unique** in `fact_stay`, and never blank.
# 3. **Every key in `fact_stay` matches a row in its dimension table**: site, CMG, disposition, service, patient, MRDx, age group, admit and discharge date keys. A blank key counts as no match.
# 4. **Dimension keys are unique**, and never blank, in all 8 dimension tables.
# 5. **Readmission flags agree**: a readmission is only set on an index stay, days to readmission are 0 to 30, and a stay marked as a readmission is an urgent admission.
# 
# Then it prints the counts of typical cases, long-stay outliers, readmission first stays (index stays) and readmissions.
# 
# If any check fails, the cell prints all results and then **stops the run**, so nothing is written. In write mode, section 8 also reads each table back after writing and stops if a row count differs.
# 
# **Why:** gold must never write a table whose numbers do not add up or whose keys break the Power BI model.


# CELL ********************

failures = []


def check(name, ok, detail=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        failures.append(name)


progress("Checks: start")

print("1. fact_stay row count")
check("fact_stay rows = expected", fact_rows == expected_fact_stay_rows,
      f"fact_stay {fact_rows:,}, expected {expected_fact_stay_rows:,}")
check("fact_stay rows = silver stays without errors", fact_rows == silver_no_error,
      f"fact_stay {fact_rows:,}, silver {silver_no_error:,}")

print("2. abstract_id unique")
n_ids = fact_stay.select("abstract_id").distinct().count()
n_blank_ids = fact_stay.filter(F.col("abstract_id").isNull()).count()
check("abstract_id unique and not blank", n_ids == fact_rows and n_blank_ids == 0,
      f"distinct {n_ids:,} of {fact_rows:,} rows, blank {n_blank_ids:,}")

print("3. every key in fact_stay matches its dimension")
FACT_KEYS = [  # fact column, dimension, dimension column
    ("institution_id", "dim_site", "institution_id"),
    ("cmg_code", "dim_cmg", "cmg_code"),
    ("discharge_disposition", "dim_disposition", "disposition_code"),
    ("mrp_service_id", "dim_service", "service_id"),
    ("patient_id", "dim_patient", "patient_id"),
    ("mrdx_code", "dim_diagnosis", "diagnosis_code"),
    ("age_group", "dim_age_group", "age_group"),
    ("admit_date_key", "dim_date", "date_key"),
    ("discharge_date_key", "dim_date", "date_key"),
]
for fcol, dim, dcol in FACT_KEYS:
    keys = gold[dim].select(F.col(dcol).alias("_k")).distinct()
    orphans = fact_stay.join(keys, F.col(fcol) == F.col("_k"), "left_anti").count()    # blank keys never match
    check(f"fact_stay.{fcol} -> {dim}.{dcol}", orphans == 0, f"rows with no match {orphans:,}")

print("4. dimension keys unique")
DIM_KEYS = {"dim_site": "institution_id", "dim_cmg": "cmg_code", "dim_date": "date_key",
            "dim_disposition": "disposition_code", "dim_service": "service_id", "dim_age_group": "age_group",
            "dim_patient": "patient_id", "dim_diagnosis": "diagnosis_code"}
dim_counts = {}
for dim, key in DIM_KEYS.items():
    n = gold[dim].count()
    n_keys = gold[dim].select(key).distinct().count()
    n_blank = gold[dim].filter(F.col(key).isNull()).count()
    dim_counts[dim] = n
    check(f"{dim}.{key} unique and not blank", n_keys == n and n_blank == 0,
          f"{n:,} rows, {n_keys:,} distinct keys, blank {n_blank:,}")

print("5. readmission flags agree")
bad_index = fact_stay.filter(F.col("has_readmission_30d") & ~F.col("is_readmit_index")).count()
bad_days = fact_stay.filter(F.col("has_readmission_30d")
                            & ~F.col("days_to_readmission").between(0, readmit_window_days)).count()
bad_return = fact_stay.filter(F.col("is_readmission_30d") & (F.col("admit_category") != "U")).count()
check("readmission only on index stays", bad_index == 0, f"rows {bad_index:,}")
check(f"days to readmission 0 to {readmit_window_days}", bad_days == 0, f"rows {bad_days:,}")
check("readmissions are urgent admissions", bad_return == 0, f"rows {bad_return:,}")

counts = fact_stay.agg(
    F.sum(F.col("is_typical_case").cast("int")).alias("typical"),
    F.sum((F.col("is_typical_case") & ~F.col("is_newborn")).cast("int")).alias("typical_no_nb"),
    F.sum(F.col("is_long_stay_outlier").cast("int")).alias("long"),
    F.sum(F.col("is_newborn").cast("int")).alias("newborn"),
    F.sum(F.col("is_readmit_index").cast("int")).alias("index_stays"),
    F.sum((F.col("is_readmit_index") & F.col("readmit_followup_complete")).cast("int")).alias("index_full"),
    F.sum(F.col("has_readmission_30d").cast("int")).alias("readmitted"),
    F.sum((F.col("has_readmission_30d") & F.col("readmit_followup_complete")).cast("int")).alias("readmitted_full"),
    F.sum(F.col("is_readmission_30d").cast("int")).alias("return_stays")).first()

print("\nCounts in fact_stay")
print(f"  stays:                                             {fact_rows:>7,}")
print(f"  newborn stays (D3):                                {counts['newborn']:>7,}")
print(f"  typical cases (all):                               {counts['typical']:>7,}")
print(f"  typical cases, newborns left out (LOS / ELOS):     {counts['typical_no_nb']:>7,}")
print(f"  long-stay outliers (D1):                           {counts['long']:>7,}")
print(f"  readmission first stays (index stays):             {counts['index_stays']:>7,}")
print(f"    with full 30-day follow-up (D6):                 {counts['index_full']:>7,}")
print(f"  index stays with a readmission:                    {counts['readmitted']:>7,}")
print(f"    with full 30-day follow-up (D6):                 {counts['readmitted_full']:>7,}")
print(f"  stays in fact_stay that are a readmission:         {counts['return_stays']:>7,}")
print(f"  readmissions whose return stay has an error (D4):  {n_readmit_error:>7,}  (return stay not in fact_stay)")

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

# ## 8. Write to lh_gold
# 
# **What:** writes `fact_stay` and the 8 dimension tables to `lh_gold.dbo` as Delta tables, in **overwrite** mode with `overwriteSchema`, so a rerun replaces each table (and its columns) instead of adding rows.
# 
# Every write goes through `write_table`, which uses the write guard from section 1 and refuses any name outside `lh_gold.dbo`. With `preview_only = True`, it only prints what it would write.
# 
# After writing, each table is **read back** and its row count compared with what was written; the run stops if one differs.
# 
# **After the first real run:** the Warehouse reads these tables with three-part names (for example `lh_gold.dbo.fact_stay`) through the lh_gold SQL analytics endpoint. The endpoint can take a short time to show new tables.

# CELL ********************

def write_table(df, table):
    full_name = tgt_name(table)
    check_target(full_name)    # the write guard from section 1: only lh_gold.dbo tables
    if preview_only:
        print(f"  preview only, not written: {full_name}")
        return
    progress(f"  {full_name}: writing")
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name)
    progress(f"  {full_name}: written")


expected_rows = {"fact_stay": fact_rows, **dim_counts}

progress("Write: start")
for t in OUTPUT_TABLES:
    write_table(gold[t], t)
progress("Write: done")

if not preview_only:
    progress("Read back: start")
    mismatched = []
    for t in OUTPUT_TABLES:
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

# ## 9. Headline numbers
# 
# **What:** prints the headline KPIs for the whole network, with the formulas from the data dictionary, next to the estimates in the design (worked out on the local CSVs). Then the same numbers by site, as a quick look at the planted patterns (Community Hospital East (CHE) long stays, Rural Hospital (RUR) ALC days). Finally frees the caches.
# 
# | KPI | Formula | Stays used |
# |---|---|---|
# | LOS / ELOS ratio | sum of acute LOS / sum of ELOS | typical cases, newborns left out (D3) |
# | Percent ALC days | sum of ALC days / sum of total LOS | all stays, newborns left out (D3) |
# | ALC rate | stays with ALC days / stays | all stays, newborns left out (D3) |
# | 30-day readmission rate | index stays with a readmission / index stays | index stays with full follow-up (D6) |
# 
# The ratio is a ratio of sums, as the data dictionary defines it, not an average of each stay's ratio.
# 
# **Why:** a quick comparison with the design estimates. A big gap means a rule was built differently from the design.


# CELL ********************

def pct(n, d):
    return 100.0 * n / d if d else float("nan")


def kpi_aggs():
    # Numerators and denominators of the 4 headline KPIs (newborns left out of LOS and ALC, D3)
    typical = F.col("is_typical_case") & ~F.col("is_newborn")
    adult = ~F.col("is_newborn")
    full = F.col("readmit_followup_complete")
    return [F.sum(F.when(typical, F.col("acute_los_days"))).alias("acute"),
            F.sum(F.when(typical, F.col("elos_days"))).alias("elos"),
            F.sum(F.when(adult, F.col("alc_los_days"))).alias("alc_days"),
            F.sum(F.when(adult, F.col("total_los_days"))).alias("total_days"),
            F.sum((adult & F.col("has_alc")).cast("int")).alias("alc_stays"),
            F.sum(adult.cast("int")).alias("stays"),
            F.sum((F.col("is_readmit_index") & full).cast("int")).alias("index_stays"),
            F.sum((F.col("has_readmission_30d") & full).cast("int")).alias("readmitted")]


def kpi_values(r):
    ratio = float(r["acute"]) / float(r["elos"]) if r["elos"] else float("nan")
    return (ratio, pct(r["alc_days"] or 0, r["total_days"] or 0), pct(r["alc_stays"] or 0, r["stays"] or 0),
            pct(r["readmitted"] or 0, r["index_stays"] or 0))


progress("Headline numbers: start")
net = fact_stay.agg(*kpi_aggs()).first()
ratio, pct_alc_days, alc_rate, readmit_rate = kpi_values(net)

print("Headline numbers, whole network (FY2024-25 and FY2025-26)\n")
print(f"  {'KPI':<44} {'gold':>10} {'design estimate':>16}")
print(f"  {'LOS / ELOS ratio, typical cases':<44} {ratio:>10.3f} {'about 1.00':>16}")
print(f"  {'Percent ALC days':<44} {pct_alc_days:>9.1f}% {'about 15.9%':>16}")
print(f"  {'ALC rate':<44} {alc_rate:>9.1f}% {'about 5.9%':>16}")
print(f"  {'30-day readmission rate (HIG conditions)':<44} {readmit_rate:>9.1f}% {'about 12.0%':>16}")
print(f"\n  based on: {net['stays']:,} stays without newborns, "
      f"{net['index_stays']:,} index stays with full follow-up, {net['readmitted']:,} readmitted")

print("\nBy site")
print(f"  {'site':<6} {'LOS / ELOS':>10} {'% ALC days':>11} {'ALC rate':>9} {'readmission':>12}")
site_rows = fact_stay.groupBy("institution_code").agg(*kpi_aggs()).orderBy("institution_code").collect()
for r in site_rows:
    s_ratio, s_alc_days, s_alc_rate, s_readmit = kpi_values(r)
    print(f"  {r['institution_code']:<6} {s_ratio:>10.3f} {s_alc_days:>10.1f}% {s_alc_rate:>8.1f}% {s_readmit:>11.1f}%")

silver["fact_discharge"].unpersist()
first_pairs.unpersist()
fact_stay.unpersist()
progress("Headline numbers: done, caches freed")
print(f"\nnb_gold_build | {'PREVIEW (nothing written)' if preview_only else 'WRITTEN to ' + target_lakehouse + '.' + target_schema}"
      f" | fact_stay {fact_rows:,} rows | gold run {run_ts:%Y-%m-%d %H:%M:%S} UTC")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
