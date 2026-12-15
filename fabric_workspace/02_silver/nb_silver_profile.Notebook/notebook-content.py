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

# # nb_silver_profile: read-only data quality profile of the bronze layer
# 
# This notebook **only reads** the 13 bronze Delta tables in `lh_bronze.dbo` and reports data quality problems, using DAD logic. It **writes nothing**: no tables, no files, no table properties. The only state it creates is Spark's in-memory cache, which goes away when the session ends.
# 
# It is the first step of silver: find and count the problems before deciding how to fix them.
# 
# **Before you run it**
# - Attach `lh_bronze` as the notebook's **default lakehouse** (the Lakehouse item, not its SQL analytics endpoint).
# - Run all cells in order. A full run takes a few minutes, since there are about 130 small checks.
# 
# **How to read the results**
# - Every check counts **rows failing** in one table. **% of rows** = rows failing / all rows in that table.
# - For each failing check it shows up to 5 sample ids (`abstract_id` for fact tables, the key column for dimension tables).
# - The 3 ingest columns (`_ingest_ts`, `_source_file`, `_batch_id`) are dropped as soon as a table is read, so they never count in any comparison.
# - Each check is numbered `section.number` (for example `4.03`), so a result can be referred to by its number.
# - A check that cannot run (missing table, unexpected error) is reported as `SKIPPED` or `ERROR` instead of stopping the notebook.
# 
# **Two views of each table**
# - **Trimmed text**: each value with leading and trailing spaces removed, and blank values turned into null. Used for blanks, text and format checks.
# - **Typed**: trimmed values cast to their real type with **safe casts** (`try_cast`): a value that does not parse becomes null and is counted, never crashes the run. Code columns are also put in upper case. The logic checks (sections 4 to 7) use this view.
# - Why: a problem that silver can fix safely (spaces, case) is counted once, in section 3, and does not hide or inflate the logic checks.
# 
# **Sections**
# 0. Parameters
# 1. Profile: row counts, blanks, distinct keys
# 2. Duplicates
# 3. Text problems: spaces, case, code formats, allowed values
# 4. Dates and ages
# 5. Stay logic and numbers
# 6. Links to dimension tables and to `fact_discharge`
# 7. Child table logic
# 8. Summary table, printed as plain text
# 
# Then: **Follow-up questions (Dec 11)**, which dig into the results of the first run.


# MARKDOWN ********************

# ## 0. Parameters
# 
# This is the notebook's **parameters cell** (tagged `parameters`), so a pipeline can pass different values later.
# - `schema_name`: the schema that holds the bronze tables.
# - `fy_start`, `fy_end`: the two fiscal years the data should cover (FY2024-25 and FY2025-26). Like the DAD, a stay belongs to the fiscal year of its **discharge** date.
# - `sample_size`: how many sample ids to show per failing check.

# PARAMETERS CELL ********************

schema_name = "dbo"        # schema of the bronze tables in the default lakehouse
fy_start = "2024-04-01"    # first day of FY2024-25
fy_end = "2026-03-31"      # last day of FY2025-26
sample_size = 5            # sample ids shown per failing check

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Setup: columns and their types
# 
# The expected columns of each table, with the kind of value each one holds. Taken from `docs/data_dictionary.md` and the CSV headers.
# 
# | Kind | Meaning | Parsed as |
# |---|---|---|
# | `int` | whole number | `try_cast(... AS BIGINT)`, only if the text is digits (optional minus sign) |
# | `dec` | decimal number | `try_cast(... AS DOUBLE)`, only if the text looks like `12` or `12.5` |
# | `date` | date, expected `yyyy-MM-dd` | `try_cast(... AS DATE)` |
# | `dt` | date and time, expected `yyyy-MM-dd HH:mm:ss` | `try_cast(... AS TIMESTAMP)` |
# | `code` | short code, expected in upper case | upper case text |
# | `label` | descriptive text, case kept | text |
# | `hash` | hashed health card number (lower-case hex) | text |
# 
# Why the digit check before `try_cast` for numbers: a cast can quietly turn `4.5` into `4` for a whole-number column. Checking the text first means such a value is counted as a bad value instead.

# CELL ********************

from datetime import datetime, timezone
from functools import lru_cache

from pyspark.sql import Window
from pyspark.sql import functions as F

INGEST_COLS = ["_ingest_ts", "_source_file", "_batch_id"]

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
    "fact_diagnosis": {
        "abstract_id": "int", "diag_seq_num": "int", "diagnosis_code": "code",
        "diagnosis_type": "code",
    },
    "fact_intervention": {
        "abstract_id": "int", "interv_seq_num": "int", "cci_code": "code",
        "intervention_date": "date", "intervention_location": "label",
    },
    "fact_scu": {
        "abstract_id": "int", "scu_seq_num": "int", "scu_unit_type": "label",
        "scu_admit_datetime": "dt", "scu_discharge_datetime": "dt",
    },
    "fact_service_transfer": {
        "abstract_id": "int", "transfer_seq_num": "int", "service_id": "int",
        "transfer_datetime": "dt",
    },
    "dim_patient": {
        "patient_id": "int", "hcn_hash": "hash", "sex": "code", "birth_date": "date",
        "postal_fsa": "code", "income_quintile": "int",
    },
    "dim_institution": {
        "institution_id": "int", "institution_code": "code", "institution_name": "label",
        "network_name": "label", "setting": "label", "oh_region": "label",
        "peer_group": "label", "staffed_beds": "int",
    },
    "dim_date": {
        "date_key": "int", "date": "date", "calendar_year": "int", "month_num": "int",
        "month_name": "label", "fiscal_year": "code", "fiscal_period": "int",
        "fiscal_quarter": "code", "weekday_name": "label", "is_weekend": "int",
        "is_stat_holiday": "int",
    },
    "dim_cmg": {
        "cmg_code": "code", "cmg_description": "label", "case_group": "label",
        "typical_elos_days": "dec", "typical_riw": "dec", "hig_readmission_selected": "code",
    },
    "dim_diagnosis": {
        "diagnosis_code": "code", "diagnosis_description": "label", "icd_chapter": "label",
    },
    "dim_intervention_code": {"cci_code": "code", "intervention_description": "label"},
    "dim_service": {"service_id": "int", "service_name": "label", "service_group": "label"},
    "dim_disposition": {
        "disposition_code": "code", "disposition_description": "label",
        "disposition_group": "label",
    },
}

FACT_TABLES = [t for t in COLUMNS if t.startswith("fact_")]
DIM_TABLES = [t for t in COLUMNS if t.startswith("dim_")]
CHILD_TABLES = ["fact_diagnosis", "fact_intervention", "fact_scu", "fact_service_transfer"]

# Column used for sample ids: abstract_id for fact tables, the key (first column) for dims
SAMPLE_ID = {t: list(cols)[0] for t, cols in COLUMNS.items()}

# Key of each table: one row per key value is expected
TABLE_KEY = {
    "fact_discharge": ["abstract_id"],
    "fact_diagnosis": ["abstract_id", "diag_seq_num"],
    "fact_intervention": ["abstract_id", "interv_seq_num"],
    "fact_scu": ["abstract_id", "scu_seq_num"],
    "fact_service_transfer": ["abstract_id", "transfer_seq_num"],
    **{t: [SAMPLE_ID[t]] for t in DIM_TABLES},
}

# Columns whose distinct count is shown in the profile
KEY_COLS = {
    "fact_discharge": ["abstract_id", "patient_id", "institution_id", "mrp_service_id",
                       "discharge_disposition", "cmg_code", "mrdx_code"],
    "fact_diagnosis": ["abstract_id", "diagnosis_code", "diagnosis_type"],
    "fact_intervention": ["abstract_id", "cci_code", "intervention_location"],
    "fact_scu": ["abstract_id", "scu_unit_type"],
    "fact_service_transfer": ["abstract_id", "service_id"],
    **{t: [SAMPLE_ID[t]] for t in DIM_TABLES},
}

# Columns that may be blank: ED times exist only for patients who came through the ED.
# They are checked against entry_code in section 4 instead.
OPTIONAL_COLS = {("fact_discharge", "ed_decision_to_admit_datetime"),
                 ("fact_discharge", "left_ed_datetime")}

print(f"{len(COLUMNS)} tables, {sum(len(c) for c in COLUMNS.values())} columns described")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Setup: helpers
# 
# - `trimmed(c)`: the value without leading or trailing whitespace; blank becomes null.
# - `typed_value(c, kind)`: the safe, typed value of an already trimmed column (null if it does not parse).
# - `run_check(...)`: runs one check. It takes a function that returns the **failing rows**, counts them, picks up to 5 sample ids, prints one line and stores the result for the summary. Any error inside a check is caught and reported, so one broken check never stops the notebook. The function is stored with the result, so the follow-up section can get all failing rows of a check by its number.
# - `retire_check(...)`: keeps the number of a removed check, so the numbers of later checks do not shift.

# CELL ********************

TRIM_RE = r"^\s+|\s+$"
INT_RE = r"^-?[0-9]+$"
DEC_RE = r"^-?[0-9]+(\.[0-9]+)?$"
DATE_RE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
DT_RE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$"


def trimmed(c):
    """Value with leading and trailing whitespace removed; blank becomes null."""
    v = F.regexp_replace(F.col(c), TRIM_RE, "")
    return F.when(v == "", F.lit(None)).otherwise(v)


def typed_value(c, kind):
    """Safe typed value of a trimmed column. Null if blank or if it does not parse."""
    col, name = F.col(c), f"`{c}`"
    if kind == "int":
        return F.when(col.rlike(INT_RE), F.expr(f"try_cast({name} AS BIGINT)"))
    if kind == "dec":
        return F.when(col.rlike(DEC_RE), F.expr(f"try_cast({name} AS DOUBLE)"))
    if kind == "date":
        return F.expr(f"try_cast({name} AS DATE)")
    if kind == "dt":
        return F.expr(f"try_cast({name} AS TIMESTAMP)")
    if kind == "code":
        return F.upper(col)
    return col  # label, hash


results = []        # one dict per check, for the summary
_check_counter = {}


def run_check(section, table, check, build, id_col=None, only_if_failing=False):
    """Run one check and store the result.

    build:  function that returns a DataFrame of the failing rows of `table`
            (it must contain id_col, used for the sample ids)
    only_if_failing: per-column checks are only listed when at least one row fails
    """
    id_col = id_col or SAMPLE_ID[table]
    n, samples, status = None, [], ""
    try:
        failing = build()
        sample_value = F.coalesce(F.col(id_col).cast("string"), F.lit("(no id)"))
        r = failing.agg(
            F.count(F.lit(1)).alias("n"),
            F.slice(F.array_sort(F.collect_set(sample_value)), 1, sample_size).alias("ids"),
        ).first()
        n, samples = r["n"], list(r["ids"] or [])
        status = "FAIL" if n > 0 else "ok"
    except KeyError as e:
        status = f"SKIPPED (table missing: {e})"
    except Exception as e:  # report and carry on
        text = str(e).strip()
        first_line = text.splitlines()[0] if text else ""
        status = f"ERROR {type(e).__name__}: {first_line[:200]}"

    if only_if_failing and n == 0:
        return

    k = _check_counter[section] = _check_counter.get(section, 0) + 1
    check_id = f"{section}.{k:02d}"
    total = row_counts.get(table)
    pct = 100.0 * n / total if (n is not None and total) else None
    results.append({"id": check_id, "table": table, "check": check, "failing": n,
                     "pct": pct, "samples": samples, "status": status,
                     "build": build})  # kept so the follow-up section can get all failing rows

    if n is None:
        print(f"  {check_id}  {table:<22} {check}\n         -> {status}")
    elif n == 0:
        print(f"  {check_id}  {table:<22} {check}: ok")
    else:
        pct_text = "" if pct is None else f" ({pct:.2f}%)"
        print(f"  {check_id}  {table:<22} {check}: {n:,} rows{pct_text}"
              f"  e.g. {', '.join(samples)}")


def retire_check(section, check, reason):
    """A removed check keeps its number, so the numbers of later checks do not shift."""
    k = _check_counter[section] = _check_counter.get(section, 0) + 1
    print(f"  {section}.{k:02d}  (removed: {check}; {reason})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load the bronze tables
# 
# Reads each table from `<schema_name>.<table>`, drops the 3 ingest columns and builds the trimmed and typed views. Nothing is written: `cache()` only keeps the data in memory for this session, so the ~130 checks do not read the tables again each time.
# 
# A missing table, or one without the expected columns, is listed and skipped. Every check that needs it is then reported as `SKIPPED`.

# CELL ********************

raw, trim, typed, row_counts, missing = {}, {}, {}, {}, []
run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

for t, cols in COLUMNS.items():
    full_name = f"{schema_name}.{t}"
    if not spark.catalog.tableExists(full_name):
        missing.append(t)
        print(f"{t:<24} (table missing)")
        continue
    df = spark.table(full_name)
    absent = [c for c in cols if c not in df.columns]
    if absent:
        missing.append(t)
        print(f"{t:<24} (columns missing: {', '.join(absent)}; table skipped)")
        continue

    raw[t] = df.select(*cols).cache()                     # ingest columns dropped
    trim[t] = raw[t].select([trimmed(c).alias(c) for c in cols]).cache()
    typed[t] = trim[t].select([typed_value(c, k).alias(c) for c, k in cols.items()]).cache()
    row_counts[t] = raw[t].count()

    extra = [c for c in df.columns if c not in cols and c not in INGEST_COLS]
    note = f"   (extra columns ignored: {', '.join(extra)})" if extra else ""
    print(f"{t:<24} {row_counts[t]:>9,} rows{note}")

print(f"\nLoaded {len(raw)} of {len(COLUMNS)} tables" + (f"; missing: {', '.join(missing)}" if missing else ""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shared views of the stays
# 
# Built once and reused by the checks in sections 4 to 7 (all read-only, in memory).
# - `D()`: typed `fact_discharge`, plus `admit_date` and `discharge_date` (the date part of the date and time).
# - `DP()`: `D()` joined to the patient's `sex` and `birth_date`, plus `calc_age`: the age in whole years on the admission date, worked out from the birth date (birthday not yet reached that year = one year less).
# - `STAYS()`: one stay window (admission to discharge) per `abstract_id`. Child rows are compared with this window. If an `abstract_id` appears twice in `fact_discharge` (section 2), one of its rows is used.
# 
# Dimension tables are de-duplicated on their key before any join, so a duplicate key in a dimension can never multiply fact rows.

# CELL ********************

@lru_cache(maxsize=None)
def D():
    return (typed["fact_discharge"]
            .withColumn("admit_date", F.to_date("admit_datetime"))
            .withColumn("discharge_date", F.to_date("discharge_datetime"))
            .cache())


@lru_cache(maxsize=None)
def DP():
    pat = (typed["dim_patient"].filter(F.col("patient_id").isNotNull())
           .dropDuplicates(["patient_id"]).select("patient_id", "sex", "birth_date"))
    a, b = F.col("admit_date"), F.col("birth_date")
    birthday_not_reached = (F.month(a) < F.month(b)) | ((F.month(a) == F.month(b)) & (F.dayofmonth(a) < F.dayofmonth(b)))
    calc_age = F.year(a) - F.year(b) - F.when(birthday_not_reached, 1).otherwise(0)
    return D().join(pat, "patient_id", "left").withColumn("calc_age", calc_age).cache()


@lru_cache(maxsize=None)
def STAYS():
    return (D().filter(F.col("abstract_id").isNotNull())
            .dropDuplicates(["abstract_id"])
            .select("abstract_id", "admit_datetime", "discharge_datetime",
                    "admit_date", "discharge_date", "alc_los_days")
            .cache())


def dim_keys(dim_table, dim_col):
    """Distinct non-null typed key values of a dimension, as one column `_k`."""
    return typed[dim_table].select(F.col(dim_col).alias("_k")).dropna().distinct()


FY_START, FY_END = F.to_date(F.lit(fy_start)), F.to_date(F.lit(fy_end))
print("Shared views defined")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Profile: row counts, blanks and distinct keys
# 
# **What:** for each table, the row count; for each column, how many values are blank (null, empty or only spaces); and for key columns, how many distinct values there are.
# 
# **Why:** a first picture of each table. A required column with blanks is a problem for silver (for example a stay with no service or no expected length of stay). Distinct counts show at a glance whether a key is unique (distinct = rows) and how many codes are in use.
# 
# The ED columns (`ed_decision_to_admit_datetime`, `left_ed_datetime`) are allowed to be blank, since only patients who came through the emergency department have them. They are checked against `entry_code` in section 4. Every other column with blanks is listed as a failing check.

# CELL ********************

for t, cols in COLUMNS.items():
    if t not in raw:
        print(f"\n{t}: table missing")
        continue
    n = row_counts[t]
    blanks = trim[t].agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).first().asDict()
    keys = KEY_COLS.get(t, [])
    distinct = trim[t].agg(*[F.countDistinct(c).alias(c) for c in keys]).first().asDict() if keys else {}

    print(f"\n{t}: {n:,} rows")
    print(f"  {'column':<32} {'blank':>9} {'% blank':>8} {'distinct':>10}")
    for c in cols:
        b = blanks[c] or 0
        pct = 100.0 * b / n if n else 0.0
        dist = f"{distinct[c]:>10,}" if c in distinct else ""
        flag = "  (allowed: ED arrivals only)" if (t, c) in OPTIONAL_COLS else ""
        print(f"  {c:<32} {b:>9,} {pct:>7.2f}% {dist}{flag}")

print("\nBlank values in required columns:")
for t, cols in COLUMNS.items():
    if t not in raw:
        continue
    for c in cols:
        if (t, c) not in OPTIONAL_COLS:
            run_check("1", t, f"blank {c}",
                      lambda t=t, c=c: trim[t].filter(F.col(c).isNull()),
                      only_if_failing=True)
if not results:
    print("  none")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Duplicates
# 
# **What:**
# - **Exact duplicate rows** in every table: rows identical in every column (ingest columns ignored). Counted as the **extra copies**, so the original is not counted. Compared on the raw text, exactly as loaded.
# - **Duplicate keys**: rows that share a key with another row (`abstract_id` in `fact_discharge`, abstract + sequence number in the child tables, the key of each dimension). All rows of the group are counted.
# - **Likely duplicate stays** in `fact_discharge`: same patient, same site, same admission date and same discharge date, but a different `abstract_id`. All rows of the group are counted.
# - *(added)* **Copies with a new id**: rows identical in every column except `abstract_id`. The strongest sign of a stay that was sent twice.
# 
# **Why:** a duplicate stay counts the patient twice: it inflates volumes, bed days and ALC days, and creates false 30-day readmissions. A duplicate key in a dimension multiplies fact rows when joined. Two different stays for the same patient cannot start and end on the same days at the same site.


# CELL ********************

def exact_copies(t):
    cols = list(COLUMNS[t])
    w = Window.partitionBy(*cols).orderBy(*cols)
    return raw[t].withColumn("_n", F.row_number().over(w)).filter(F.col("_n") > 1)


def duplicate_key_rows(t):
    key = TABLE_KEY[t]
    w = Window.partitionBy(*key)
    return (typed[t].dropna(subset=key)
            .withColumn("_n", F.count(F.lit(1)).over(w))
            .filter(F.col("_n") > 1))


def likely_duplicate_stays():
    keys = ["patient_id", "institution_id", "admit_date", "discharge_date"]
    w = Window.partitionBy(*keys)
    return (D().dropna(subset=keys + ["abstract_id"])
            .withColumn("_ids", F.size(F.collect_set("abstract_id").over(w)))
            .filter(F.col("_ids") > 1))


def copies_with_new_id():
    cols = [c for c in COLUMNS["fact_discharge"] if c != "abstract_id"]
    w = Window.partitionBy(*cols)
    return (trim["fact_discharge"].filter(F.col("abstract_id").isNotNull())
            .withColumn("_ids", F.size(F.collect_set("abstract_id").over(w)))
            .filter(F.col("_ids") > 1))


for t in COLUMNS:
    run_check("2", t, "exact duplicate rows (extra copies)", lambda t=t: exact_copies(t))
for t in COLUMNS:
    run_check("2", t, f"duplicate key ({', '.join(TABLE_KEY[t])}), all rows in group",
              lambda t=t: duplicate_key_rows(t))
run_check("2", "fact_discharge",
          "likely duplicate stay: same patient, site, admit date, discharge date, different abstract_id",
          likely_duplicate_stays)
run_check("2", "fact_discharge", "identical in every column except abstract_id (added)",
          copies_with_new_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Text problems
# 
# **What:**
# - **Leading or trailing spaces** in any column of any table (values that are only spaces count as blanks in section 1, not here).
# - **Lower or mixed case** in code columns (for example `u` instead of `U`, or `j18.9` instead of `J18.9`).
# - **Code formats**, checked on the trimmed, upper-cased code so that spaces and case are not counted twice:
# 
# | Code | Expected format |
# |---|---|
# | ICD-10-CA diagnosis (`mrdx_code`, `diagnosis_code`) | letter, 2 digits, then optionally a dot and 1 to 4 characters (`J18.9`, `C61`, `S72.00`) |
# | CMG (`cmg_code`) | `S` and 2 digits (the project's simplified groups S01 to S28) |
# | CCI intervention (`cci_code`) | section digit, 2 letters, 2 digits, with dots (`1.VA.53`) |
# | Discharge disposition | 2 digits, leading zero kept (`05`, not `5`) |
# | Postal area (`postal_fsa`) | *(added)* Ontario FSA: K, L, M, N or P, then a digit and a letter |
# | Health card hash (`hcn_hash`) | *(added)* 12 lower-case hex characters |
# | Site code, fiscal year, fiscal quarter | *(added)* 3 letters; `FY2024-25`; `Q1` to `Q4` |
# 
# - *(added)* **Allowed values** for short code lists from the data dictionary: admit category (L, U, N), entry code (E, D, C, P, N), ambulance (G, A, N), diagnosis type (M, 1, 2, 3), sex (F, M, plus the DAD codes O and U), readmission flag (Y, N), SCU unit type, intervention location and site setting.
# 
# **Why:** codes are join keys. `J18.9 ` with a trailing space, or `j18.9`, will not match `dim_diagnosis`, and a stay quietly drops out of a case type. A disposition of `5` instead of `05` loses its meaning. A badly formed code (such as a placeholder) means coding was not finished. Spaces and case are safe for silver to fix; bad formats and unknown values must be flagged.


# CELL ********************

ICD10CA_RE = r"^[A-Z][0-9]{2}(\.[0-9A-Z]{1,4})?$"
CMG_RE = r"^S[0-9]{2}$"
CCI_RE = r"^[1-8]\.[A-Z]{2}\.[0-9]{2}(\.[A-Z0-9-]+)?$"
DISP_RE = r"^[0-9]{2}$"

FORMAT_CHECKS = [
    ("fact_discharge", "mrdx_code", ICD10CA_RE, "ICD-10-CA format"),
    ("fact_diagnosis", "diagnosis_code", ICD10CA_RE, "ICD-10-CA format"),
    ("dim_diagnosis", "diagnosis_code", ICD10CA_RE, "ICD-10-CA format"),
    ("fact_discharge", "cmg_code", CMG_RE, "CMG format S + 2 digits"),
    ("dim_cmg", "cmg_code", CMG_RE, "CMG format S + 2 digits"),
    ("fact_intervention", "cci_code", CCI_RE, "CCI format like 1.VA.53"),
    ("dim_intervention_code", "cci_code", CCI_RE, "CCI format like 1.VA.53"),
    ("fact_discharge", "discharge_disposition", DISP_RE, "2 digits, leading zero kept"),
    ("dim_disposition", "disposition_code", DISP_RE, "2 digits, leading zero kept"),
    ("dim_patient", "postal_fsa", r"^[KLMNP][0-9][A-Z]$", "Ontario FSA (added)"),
    ("dim_patient", "hcn_hash", r"^[0-9a-f]{12}$", "12 lower-case hex characters (added)"),
    ("dim_institution", "institution_code", r"^[A-Z]{3}$", "3 letters (added)"),
    ("dim_date", "fiscal_year", r"^FY[0-9]{4}-[0-9]{2}$", "like FY2024-25 (added)"),
    ("dim_date", "fiscal_quarter", r"^Q[1-4]$", "Q1 to Q4 (added)"),
]

ALLOWED_VALUES = [
    ("fact_discharge", "admit_category", ["L", "U", "N"]),
    ("fact_discharge", "entry_code", ["E", "D", "C", "P", "N"]),
    ("fact_discharge", "admit_via_ambulance", ["G", "A", "N"]),
    ("fact_diagnosis", "diagnosis_type", ["M", "1", "2", "3"]),
    ("dim_patient", "sex", ["F", "M", "O", "U"]),
    ("dim_cmg", "hig_readmission_selected", ["Y", "N"]),
    ("fact_scu", "scu_unit_type",
     ["Medical/Surgical ICU", "Surgical ICU", "Coronary Care Unit", "Neonatal ICU"]),
    ("fact_intervention", "intervention_location",
     ["Operating Room", "Endoscopy Suite", "Cardiac Cath Lab", "Delivery Room", "ICU", "Inpatient Unit"]),
    ("dim_institution", "setting", ["Urban", "Suburban", "Rural"]),
]

print("Leading or trailing spaces (only columns with at least one are listed):")
for t, cols in COLUMNS.items():
    if t not in raw:
        continue
    for c in cols:
        run_check("3", t, f"leading or trailing spaces in {c}",
                  lambda t=t, c=c: raw[t].filter(F.col(c).rlike(r"^\s|\s$") & trimmed(c).isNotNull()),
                  only_if_failing=True)

print("\nLower or mixed case in code columns (only columns with at least one are listed):")
for t, cols in COLUMNS.items():
    if t not in raw:
        continue
    for c, kind in cols.items():
        if kind == "code":
            run_check("3", t, f"lower or mixed case in {c}",
                      lambda t=t, c=c: trim[t].filter(F.col(c) != F.upper(F.col(c))),
                      only_if_failing=True)

print("\nCode formats:")
for t, c, pattern, label in FORMAT_CHECKS:
    run_check("3", t, f"{c} not in expected format: {label}",
              lambda t=t, c=c, p=pattern: typed[t].filter(F.col(c).isNotNull() & ~F.col(c).rlike(p)))

print("\nAllowed values (added):")
for t, c, allowed in ALLOWED_VALUES:
    run_check("3", t, f"{c} not one of {', '.join(allowed)}",
              lambda t=t, c=c, a=allowed: typed[t].filter(F.col(c).isNotNull() & ~F.col(c).isin(a)))
    if COLUMNS[t][c] == "label":
        lower_allowed = [v.lower() for v in allowed]
        run_check("3", t, f"{c} differs from an allowed value only by case",
                  lambda t=t, c=c, a=allowed, la=lower_allowed: typed[t].filter(
                      ~F.col(c).isin(a) & F.lower(F.col(c)).isin(la)),
                  only_if_failing=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Dates and ages
# 
# **What:**
# - **Values that do not parse** as a date (or date and time) in any date column, and *(added)* values that parse but are not in the expected format (`yyyy-MM-dd` or `yyyy-MM-dd HH:mm:ss`). Only columns with problems are listed.
# - **Discharge before admission** (compared on date and time).
# - **Dates outside the 2 fiscal years**: the discharge date must fall between `fy_start` and `fy_end`, since a stay belongs to the fiscal year of its discharge. The admission date may fall before `fy_start` (a stay discharged in April 2024 can start in March), but not after `fy_end`.
# - **Birth date after the admission date.**
# - **Impossible ages**: `age_at_admission` below 0 or above 120, and a birth date that gives an age above 120.
# - **Age does not match the birth date**: `age_at_admission` compared with the age worked out from `dim_patient.birth_date`, flagged when they differ by **more than 1 year**.
#   - *Removed Dec 11:* check 4.07 (any difference) flagged 24,337 rows. The source most likely counts age by calendar year only (admission year minus birth year), so a difference of 1 year is normal. Its number 4.07 is kept free, so the later check numbers do not change.
# - *(added)* **Emergency department (ED) times**, from the DAD definition of ED boarding time (left ED minus decision to admit):
#   - an ED arrival (`entry_code` E) with no readable decision-to-admit time, or no readable left-ED time
#   - a patient who did not come through the ED but has ED times
#   - left the ED before the decision to admit (negative boarding time)
#   - left the ED after discharge
# - *(added)* **`dim_date` consistency**: `date_key` matches the date, the fiscal year matches the April-to-March rule, and `is_weekend` matches the weekday.
# 
# **Why:** LOS, fiscal year, age group, ELOS and readmission windows are all worked out from these dates. A discharge before admission gives a negative stay; a date outside the period puts a stay in the wrong year; a wrong age moves a patient into the wrong age group and ELOS. A missing or reversed ED time breaks the ED boarding measure.


# CELL ********************

print("Values that do not parse, or parse but are not in the expected format (only columns with problems):")
for t, cols in COLUMNS.items():
    if t not in raw:
        continue
    for c, kind in cols.items():
        if kind in ("date", "dt"):
            fmt = DATE_RE if kind == "date" else DT_RE
            fmt_label = "yyyy-MM-dd" if kind == "date" else "yyyy-MM-dd HH:mm:ss"
            run_check("4", t, f"{c} does not parse as a {'date' if kind == 'date' else 'date and time'}",
                      lambda t=t, c=c, k=kind: trim[t].filter(F.col(c).isNotNull() & typed_value(c, k).isNull()),
                      only_if_failing=True)
            run_check("4", t, f"{c} parses but is not {fmt_label} (added)",
                      lambda t=t, c=c, k=kind, f=fmt: trim[t].filter(typed_value(c, k).isNotNull() & ~F.col(c).rlike(f)),
                      only_if_failing=True)

print("\nStay dates:")
run_check("4", "fact_discharge", "discharge before admission (date and time)",
          lambda: D().filter(F.col("discharge_datetime") < F.col("admit_datetime")))
run_check("4", "fact_discharge", f"discharge date outside {fy_start} to {fy_end}",
          lambda: D().filter((F.col("discharge_date") < FY_START) | (F.col("discharge_date") > FY_END)))
run_check("4", "fact_discharge", f"admission date after {fy_end}",
          lambda: D().filter(F.col("admit_date") > FY_END))

print("\nBirth dates and ages:")
run_check("4", "fact_discharge", "birth date after admission date",
          lambda: DP().filter(F.col("birth_date") > F.col("admit_date")))
run_check("4", "fact_discharge", "age_at_admission below 0 or above 120",
          lambda: D().filter((F.col("age_at_admission") < 0) | (F.col("age_at_admission") > 120)))
run_check("4", "fact_discharge", "age from birth date above 120 at admission",
          lambda: DP().filter(F.col("calc_age") > 120))
retire_check("4", "age_at_admission does not match birth date (any difference)",
             "removed Dec 11, 24,337 false alarms")
run_check("4", "fact_discharge", "age_at_admission differs from birth date by more than 1 year",
          lambda: DP().filter(F.abs(F.col("age_at_admission") - F.col("calc_age")) > 1))

print("\nED times (added):")
is_ed = F.col("entry_code") == "E"
not_ed = F.col("entry_code").isNotNull() & (F.col("entry_code") != "E")
run_check("4", "fact_discharge", "ED arrival with no readable ed_decision_to_admit_datetime",
          lambda: D().filter(is_ed & F.col("ed_decision_to_admit_datetime").isNull()))
run_check("4", "fact_discharge", "ED arrival with no readable left_ed_datetime",
          lambda: D().filter(is_ed & F.col("left_ed_datetime").isNull()))
run_check("4", "fact_discharge", "not an ED arrival but has ED times",
          lambda: D().filter(not_ed & (F.col("ed_decision_to_admit_datetime").isNotNull()
                                       | F.col("left_ed_datetime").isNotNull())))
run_check("4", "fact_discharge", "left ED before decision to admit (negative boarding time)",
          lambda: D().filter(F.col("left_ed_datetime") < F.col("ed_decision_to_admit_datetime")))
run_check("4", "fact_discharge", "left ED after discharge",
          lambda: D().filter(F.col("left_ed_datetime") > F.col("discharge_datetime")))

print("\ndim_date consistency (added):")
dd_year = F.when(F.month("date") >= 4, F.year("date")).otherwise(F.year("date") - 1)
expected_fy = F.concat(F.lit("FY"), dd_year.cast("string"), F.lit("-"),
                       F.lpad(((dd_year + 1) % 100).cast("string"), 2, "0"))
run_check("4", "dim_date", "date_key does not match date (yyyyMMdd)",
          lambda: typed["dim_date"].filter(F.date_format("date", "yyyyMMdd").cast("bigint") != F.col("date_key")))
run_check("4", "dim_date", "fiscal_year does not match date (April to March)",
          lambda: typed["dim_date"].filter(F.col("fiscal_year") != expected_fy))
run_check("4", "dim_date", "is_weekend does not match the weekday",
          lambda: typed["dim_date"].filter(F.col("is_weekend") != F.dayofweek("date").isin(1, 7).cast("int")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Stay logic and numbers
# 
# **What:**
# - **Numbers that do not parse** in any number column (for example text, or a decimal in a whole-number column). Only columns with problems are listed.
# - **Length of stay (LOS) vs dates.** The data dictionary defines `total_los_days` as *discharge date minus admission date, minimum 1* (calendar dates, times ignored). Checked only where both dates are readable and discharge is not before admission, since those rows are already counted in section 4.
# - **acute + ALC = total**: the dictionary says `acute_los_days + alc_los_days = total_los_days`.
# - **Alternate Level of Care (ALC) days** negative, or greater than the total LOS.
# - **Negative or impossible numbers**: total LOS below 1, acute days negative, comorbidity level outside 0 to 4, RIW or ELOS zero or negative, SCU hours negative.
# - *(added)* **SCU hours longer than the whole stay**, and **very long stays** (total LOS over 365 days). A long stay can be real, so this one is a flag to review, not an error.
# - *(added)* Ranges in the dimensions and child tables: income quintile 1 to 5, staffed beds above 0, typical ELOS and RIW above 0, sequence numbers 1 or more.
# 
# **Why:** LOS, ALC days, ELOS and RIW are the numbers the gold layer adds up. One stay with ALC days greater than its LOS, or a negative LOS, distorts the % ALC days and LOS/ELOS for the whole site. A stay with no ELOS (grouping failed) drops out of LOS/ELOS completely.


# CELL ********************

print("Numbers that do not parse (only columns with problems):")
for t, cols in COLUMNS.items():
    if t not in raw:
        continue
    for c, kind in cols.items():
        if kind in ("int", "dec"):
            what = "a whole number" if kind == "int" else "a number"
            run_check("5", t, f"{c} is not {what}",
                      lambda t=t, c=c, k=kind: trim[t].filter(F.col(c).isNotNull() & typed_value(c, k).isNull()),
                      only_if_failing=True)

print("\nLength of stay:")
los_from_dates = F.greatest(F.datediff("discharge_date", "admit_date"), F.lit(1))
run_check("5", "fact_discharge", "total_los_days does not equal discharge date minus admit date (min 1)",
          lambda: D().filter((F.col("discharge_date") >= F.col("admit_date"))
                             & (F.col("total_los_days") != los_from_dates)))
run_check("5", "fact_discharge", "acute_los_days + alc_los_days does not equal total_los_days",
          lambda: D().filter(F.col("acute_los_days") + F.col("alc_los_days") != F.col("total_los_days")))
run_check("5", "fact_discharge", "alc_los_days negative",
          lambda: D().filter(F.col("alc_los_days") < 0))
run_check("5", "fact_discharge", "alc_los_days greater than total_los_days",
          lambda: D().filter(F.col("alc_los_days") > F.col("total_los_days")))
run_check("5", "fact_discharge", "total_los_days below 1",
          lambda: D().filter(F.col("total_los_days") < 1))
run_check("5", "fact_discharge", "acute_los_days negative",
          lambda: D().filter(F.col("acute_los_days") < 0))
run_check("5", "fact_discharge", "total_los_days over 365 (very long stay, review) (added)",
          lambda: D().filter(F.col("total_los_days") > 365))

print("\nOther numbers:")
run_check("5", "fact_discharge", "comorbidity_level outside 0 to 4",
          lambda: D().filter(~F.col("comorbidity_level").between(0, 4)))
run_check("5", "fact_discharge", "riw zero or negative",
          lambda: D().filter(F.col("riw") <= 0))
run_check("5", "fact_discharge", "elos_days zero or negative",
          lambda: D().filter(F.col("elos_days") <= 0))
run_check("5", "fact_discharge", "scu_hours negative",
          lambda: D().filter(F.col("scu_hours") < 0))
stay_hours = (F.col("discharge_datetime").cast("long") - F.col("admit_datetime").cast("long")) / 3600.0
run_check("5", "fact_discharge", "scu_hours longer than the whole stay (added)",
          lambda: D().filter((F.col("discharge_datetime") >= F.col("admit_datetime"))
                             & (F.col("scu_hours") > stay_hours)))

print("\nDimension and child table ranges (added):")
run_check("5", "dim_patient", "income_quintile outside 1 to 5",
          lambda: typed["dim_patient"].filter(~F.col("income_quintile").between(1, 5)))
run_check("5", "dim_institution", "staffed_beds zero or negative",
          lambda: typed["dim_institution"].filter(F.col("staffed_beds") <= 0))
run_check("5", "dim_cmg", "typical_elos_days or typical_riw zero or negative",
          lambda: typed["dim_cmg"].filter((F.col("typical_elos_days") <= 0) | (F.col("typical_riw") <= 0)))
for t in CHILD_TABLES:
    seq = TABLE_KEY[t][1]
    run_check("5", t, f"{seq} below 1", lambda t=t, s=seq: typed[t].filter(F.col(s) < 1))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Links
# 
# **What:**
# - **Codes in fact tables that are not in their dimension table**:
# 
# | Fact column | Dimension |
# |---|---|
# | `fact_discharge.institution_id` | `dim_institution` |
# | `fact_discharge.patient_id` | `dim_patient` |
# | `fact_discharge.cmg_code` | `dim_cmg` |
# | `fact_discharge.mrdx_code` | `dim_diagnosis` |
# | `fact_discharge.mrp_service_id` | `dim_service` |
# | `fact_discharge.discharge_disposition` | `dim_disposition` |
# | `fact_discharge` admission and discharge dates | `dim_date` |
# | `fact_diagnosis.diagnosis_code` | `dim_diagnosis` |
# | `fact_intervention.cci_code` | `dim_intervention_code` |
# | `fact_intervention.intervention_date` *(added)* | `dim_date` |
# | `fact_service_transfer.service_id` | `dim_service` |
# 
# - **Orphan child rows**: rows in `fact_diagnosis`, `fact_intervention`, `fact_scu` and `fact_service_transfer` whose `abstract_id` is not in `fact_discharge`.
# 
# Compared on the typed values (trimmed, upper case, numbers as numbers), and blank values are skipped, so a code that only fails because of a space, case or a blank is counted in sections 1 and 3 instead, not here.
# 
# **Why:** a code that is not in its dimension means the stay falls out of every report sliced by that dimension (site, case type, diagnosis, service, discharge destination). An invalid disposition also breaks the readmission rule, which excludes deaths and transfers. An orphan child row is a diagnosis or procedure that belongs to no stay.


# CELL ********************

def not_in_dim(df, col, dim_table, dim_col):
    keys = dim_keys(dim_table, dim_col)
    return df.filter(F.col(col).isNotNull()).join(keys, F.col(col) == F.col("_k"), "left_anti")


LINKS = [
    ("fact_discharge", "institution_id", "dim_institution", "institution_id"),
    ("fact_discharge", "patient_id", "dim_patient", "patient_id"),
    ("fact_discharge", "cmg_code", "dim_cmg", "cmg_code"),
    ("fact_discharge", "mrdx_code", "dim_diagnosis", "diagnosis_code"),
    ("fact_discharge", "mrp_service_id", "dim_service", "service_id"),
    ("fact_discharge", "discharge_disposition", "dim_disposition", "disposition_code"),
    ("fact_diagnosis", "diagnosis_code", "dim_diagnosis", "diagnosis_code"),
    ("fact_intervention", "cci_code", "dim_intervention_code", "cci_code"),
    ("fact_intervention", "intervention_date", "dim_date", "date"),
    ("fact_service_transfer", "service_id", "dim_service", "service_id"),
]

print("Codes not in their dimension table:")
for t, c, dt, dc in LINKS:
    added = " (added)" if c == "intervention_date" else ""
    run_check("6", t, f"{c} not in {dt}.{dc}{added}",
              lambda t=t, c=c, dt=dt, dc=dc: not_in_dim(typed[t], c, dt, dc))
run_check("6", "fact_discharge", "admission date not in dim_date",
          lambda: not_in_dim(D(), "admit_date", "dim_date", "date"))
run_check("6", "fact_discharge", "discharge date not in dim_date",
          lambda: not_in_dim(D(), "discharge_date", "dim_date", "date"))

print("\nChild rows whose abstract_id is not in fact_discharge:")
for t in CHILD_TABLES:
    run_check("6", t, "abstract_id not in fact_discharge",
              lambda t=t: not_in_dim(typed[t], "abstract_id", "fact_discharge", "abstract_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Child table logic
# 
# **What:**
# - **Most responsible diagnosis (MRDx)**: each abstract should have exactly one diagnosis of type M. Counted on `fact_discharge` rows: abstracts with no type M, and abstracts with more than one.
# - *(added)* The type M diagnosis should be sequence 1, and sequence 1 should be type M (counted on `fact_diagnosis` rows).
# - *(added)* `fact_discharge.mrdx_code` should be the same code as the type M diagnosis (the dictionary says so).
# - *(added)* `comorbidity_level` should match the number of type 1 and type 2 diagnoses, capped at 4 (how the dictionary and Phase 1 notes define it).
# - **Special Care Unit (SCU) visits** inside the stay: the visit starts on or after admission, ends on or before discharge, and *(added)* does not end before it starts. *(added)* `fact_discharge.scu_hours` should match the total hours of the SCU visits (within 1 hour, allowing for rounding).
# - **Service transfers** inside the stay: no transfer before admission or after discharge. *(added)* Transfers in sequence order should also be in time order, and every abstract should have at least its admitting service.
# - *(added)* **ALC consistency**: the DAD records the switch to ALC as a transfer to service 99. So ALC days should come with a service 99 transfer, a service 99 transfer should come with ALC days, and ALC days should be about the discharge date minus the ALC start date (within 1 day).
# - *(added)* **Intervention date** inside the stay (between the admission date and the discharge date). A procedure done in the ED just before admission can be real, so read this one as a flag to review.
# - *(added)* **Patient-level logic**: a patient admitted again after a stay that ended in death (dispositions 72, 73, 74 or 08), and overlapping stays for the same patient (admitted before their previous stay was discharged; stays with the same admission and discharge dates are left out here, since they are counted as likely duplicates in section 2).
# - *(added)* **Newborns**: a newborn abstract (CMG S28, admit category N or entry code N) should have age 0.
# - *(added)* **Sex-specific codes**: obstetric diagnoses (ICD-10-CA chapter O, Z37 outcome of delivery, D25 uterine fibroid), delivery CMGs S01 and S02, delivery and hysterectomy interventions (5.MD, 1.RM) on a male patient; prostate cancer (C61) or prostatectomy (1.QT) on a female patient.
# 
# Child rows are compared with one stay window per `abstract_id` (see `STAYS()` above). All comparisons use date and time unless the check says date.
# 
# **Why:** the MRDx drives the case type, ELOS and the 30-day readmission rule, so an abstract with zero or two MRDx is ungroupable. SCU visits and service transfers outside the stay mean a date was typed wrong, and the ALC transfer is where ALC days come from. Overlaps, activity after death, and sex or age conflicts are standard DAD edit checks: each one is impossible in a real stay.


# CELL ********************

@lru_cache(maxsize=None)
def DX():
    """Per abstract: number of type M diagnoses, number of type 1 and 2, and the type M code."""
    return (typed["fact_diagnosis"].filter(F.col("abstract_id").isNotNull())
            .groupBy("abstract_id")
            .agg(F.sum((F.col("diagnosis_type") == "M").cast("int")).alias("n_m"),
                 F.sum(F.col("diagnosis_type").isin("1", "2").cast("int")).alias("n_type12"),
                 F.max(F.when(F.col("diagnosis_type") == "M", F.col("diagnosis_code"))).alias("m_code"))
            .cache())


def discharge_with_dx():
    return D().filter(F.col("abstract_id").isNotNull()).join(DX(), "abstract_id", "left")


print("Most responsible diagnosis:")
run_check("7", "fact_discharge", "abstract has no type M diagnosis",
          lambda: discharge_with_dx().filter(F.coalesce(F.col("n_m"), F.lit(0)) == 0))
run_check("7", "fact_discharge", "abstract has more than one type M diagnosis",
          lambda: discharge_with_dx().filter(F.col("n_m") > 1))
run_check("7", "fact_diagnosis", "type M not at sequence 1, or sequence 1 not type M (added)",
          lambda: typed["fact_diagnosis"].filter(
              ((F.col("diagnosis_type") == "M") & (F.col("diag_seq_num") != 1))
              | ((F.col("diag_seq_num") == 1) & (F.col("diagnosis_type") != "M"))))
run_check("7", "fact_discharge", "mrdx_code differs from the type M diagnosis code (added)",
          lambda: discharge_with_dx().filter((F.col("n_m") == 1) & (F.col("mrdx_code") != F.col("m_code"))))
run_check("7", "fact_discharge", "comorbidity_level does not match type 1 + type 2 diagnoses, max 4 (added)",
          lambda: discharge_with_dx().filter(
              F.col("comorbidity_level") != F.least(F.coalesce(F.col("n_type12"), F.lit(0)), F.lit(4))))


def child_with_stay(t):
    return typed[t].join(STAYS(), "abstract_id", "inner")


print("\nSpecial Care Unit (SCU) visits:")
run_check("7", "fact_scu", "SCU visit starts before admission",
          lambda: child_with_stay("fact_scu").filter(F.col("scu_admit_datetime") < F.col("admit_datetime")))
run_check("7", "fact_scu", "SCU visit ends after discharge",
          lambda: child_with_stay("fact_scu").filter(F.col("scu_discharge_datetime") > F.col("discharge_datetime")))
run_check("7", "fact_scu", "SCU visit ends before it starts (added)",
          lambda: typed["fact_scu"].filter(F.col("scu_discharge_datetime") < F.col("scu_admit_datetime")))


def scu_hours_mismatch():
    visit_hours = (F.col("scu_discharge_datetime").cast("long") - F.col("scu_admit_datetime").cast("long")) / 3600.0
    per_abstract = (typed["fact_scu"].groupBy("abstract_id")
                    .agg(F.sum(visit_hours).alias("visit_hours")))
    return (D().filter(F.col("abstract_id").isNotNull() & F.col("scu_hours").isNotNull())
            .join(per_abstract, "abstract_id", "left")
            .filter(F.abs(F.col("scu_hours") - F.coalesce(F.col("visit_hours"), F.lit(0.0))) > 1.0))


run_check("7", "fact_discharge", "scu_hours differs from total SCU visit hours by more than 1 hour (added)",
          scu_hours_mismatch)

print("\nService transfers:")
run_check("7", "fact_service_transfer", "transfer before admission",
          lambda: child_with_stay("fact_service_transfer").filter(F.col("transfer_datetime") < F.col("admit_datetime")))
run_check("7", "fact_service_transfer", "transfer after discharge",
          lambda: child_with_stay("fact_service_transfer").filter(F.col("transfer_datetime") > F.col("discharge_datetime")))


def transfers_out_of_order():
    w = Window.partitionBy("abstract_id").orderBy("transfer_seq_num")
    return (typed["fact_service_transfer"]
            .withColumn("_prev", F.lag("transfer_datetime").over(w))
            .filter(F.col("transfer_datetime") < F.col("_prev")))


run_check("7", "fact_service_transfer", "transfer earlier than the previous sequence number (added)",
          transfers_out_of_order)
run_check("7", "fact_discharge", "abstract has no service transfer rows (added)",
          lambda: D().filter(F.col("abstract_id").isNotNull())
                     .join(typed["fact_service_transfer"].select("abstract_id").distinct(), "abstract_id", "left_anti"))


@lru_cache(maxsize=None)
def ALC():
    """Per abstract: number of service 99 (ALC) rows, and ALC days from the transfer dates."""
    w = Window.partitionBy("abstract_id").orderBy("transfer_seq_num")
    st = (typed["fact_service_transfer"].filter(F.col("abstract_id").isNotNull())
          .withColumn("_next", F.lead("transfer_datetime").over(w)))
    return (st.filter(F.col("service_id") == 99)
            .join(STAYS().select("abstract_id", "discharge_datetime"), "abstract_id", "inner")
            .withColumn("_end", F.coalesce(F.col("_next"), F.col("discharge_datetime")))
            .groupBy("abstract_id")
            .agg(F.count(F.lit(1)).alias("n_alc_rows"),
                 F.sum(F.datediff(F.to_date("_end"), F.to_date("transfer_datetime"))).alias("alc_days_calc"))
            .cache())


def discharge_with_alc():
    return D().filter(F.col("abstract_id").isNotNull()).join(ALC(), "abstract_id", "left")


print("\nALC consistency (added):")
run_check("7", "fact_discharge", "alc_los_days above 0 but no ALC (service 99) transfer",
          lambda: discharge_with_alc().filter((F.col("alc_los_days") > 0) & F.col("n_alc_rows").isNull()))
run_check("7", "fact_discharge", "ALC (service 99) transfer but alc_los_days is 0",
          lambda: discharge_with_alc().filter(F.col("n_alc_rows").isNotNull() & (F.col("alc_los_days") == 0)))
run_check("7", "fact_discharge", "alc_los_days differs from days after the ALC transfer by more than 1",
          lambda: discharge_with_alc().filter(F.abs(F.col("alc_los_days") - F.col("alc_days_calc")) > 1))

print("\nInterventions (added):")
run_check("7", "fact_intervention", "intervention date outside the stay (review)",
          lambda: child_with_stay("fact_intervention").filter(
              (F.col("intervention_date") < F.col("admit_date")) | (F.col("intervention_date") > F.col("discharge_date"))))

print("\nPatient-level logic (added):")
DEATH_CODES = ["72", "73", "74", "08"]


def admitted_after_death():
    deaths = (D().filter(F.col("discharge_disposition").isin(DEATH_CODES) & F.col("patient_id").isNotNull())
              .groupBy("patient_id").agg(F.min("discharge_datetime").alias("_death_dt")))
    return D().join(deaths, "patient_id", "inner").filter(F.col("admit_datetime") > F.col("_death_dt"))


def overlapping_stays():
    w = Window.partitionBy("patient_id").orderBy("admit_datetime", "abstract_id")
    x = (D().dropna(subset=["patient_id", "admit_datetime", "discharge_datetime"])
         .withColumn("_prev_dis", F.lag("discharge_datetime").over(w))
         .withColumn("_prev_ad", F.lag("admit_date").over(w))
         .withColumn("_prev_dd", F.lag("discharge_date").over(w)))
    same_dates = (F.col("admit_date") == F.col("_prev_ad")) & (F.col("discharge_date") == F.col("_prev_dd"))
    return x.filter((F.col("admit_datetime") < F.col("_prev_dis")) & ~same_dates)


run_check("7", "fact_discharge", "admitted after a stay that ended in death (72, 73, 74, 08)",
          admitted_after_death)
run_check("7", "fact_discharge", "admitted before the same patient's previous stay was discharged",
          overlapping_stays)

print("\nNewborns and sex-specific codes (added):")
is_newborn = (F.col("cmg_code") == "S28") | (F.col("admit_category") == "N") | (F.col("entry_code") == "N")
run_check("7", "fact_discharge", "newborn abstract (CMG S28, admit category N or entry code N) with age above 0",
          lambda: D().filter(is_newborn & (F.col("age_at_admission") > 0)))

FEMALE_DX_RE, MALE_DX_RE = r"^(O|Z37|D25)", r"^C61"
FEMALE_CCI_RE, MALE_CCI_RE = r"^(5\.MD\.|1\.RM\.)", r"^1\.QT\."


def sex_code_conflicts():
    def flags(df, code_col, f_re, m_re, extra_f=F.lit(False)):
        return df.select("abstract_id",
                         (F.coalesce(F.col(code_col).rlike(f_re), F.lit(False)) | extra_f).cast("int").alias("f"),
                         F.coalesce(F.col(code_col).rlike(m_re), F.lit(False)).cast("int").alias("m"))
    all_flags = (flags(typed["fact_diagnosis"], "diagnosis_code", FEMALE_DX_RE, MALE_DX_RE)
                 .unionByName(flags(typed["fact_intervention"], "cci_code", FEMALE_CCI_RE, MALE_CCI_RE))
                 .unionByName(flags(D(), "mrdx_code", FEMALE_DX_RE, MALE_DX_RE,
                                    F.coalesce(F.col("cmg_code").isin("S01", "S02"), F.lit(False))))
                 .filter(F.col("abstract_id").isNotNull())
                 .groupBy("abstract_id").agg(F.max("f").alias("f"), F.max("m").alias("m")))
    return (DP().join(all_flags, "abstract_id", "inner")
            .filter(((F.col("sex") == "M") & (F.col("f") == 1)) | ((F.col("sex") == "F") & (F.col("m") == 1))))


run_check("7", "fact_discharge", "sex-specific code on the other sex (obstetric/uterine on M, prostate on F)",
          sex_code_conflicts)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Summary
# 
# **What:** one table with every check: table, check (with its number), rows failing and % of the table's rows. The display below also has the sample ids. The cell after it prints the same table as plain text, to copy and paste into a chat or into the Phase 3 notes.
# 
# Per-column checks (blanks, spaces, case, values that do not parse) are only listed when at least one row fails. Every other check is listed even when it passes, so a `0` is a real result.

# CELL ********************

summary_rows = [(r["table"], f'{r["id"]} {r["check"]}', r["failing"],
                 None if r["pct"] is None else round(r["pct"], 2),
                 ", ".join(r["samples"]), r["status"]) for r in results]
summary_df = spark.createDataFrame(
    summary_rows,
    "table string, check string, rows_failing long, pct_of_rows double, sample_ids string, status string")
display(summary_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def fmt_failing(r):
    if r["failing"] is None:
        return r["status"].split(" ")[0]          # ERROR or SKIPPED
    return f'{r["failing"]:,}'


def fmt_pct(r):
    return "" if r["pct"] is None else f'{r["pct"]:.2f}%'


table_w = max([len("table")] + [len(r["table"]) for r in results])
check_w = max([len("check")] + [len(f'{r["id"]} {r["check"]}') for r in results])

lines = [
    f"nb_silver_profile | schema {schema_name} | fiscal years {fy_start} to {fy_end} | run {run_ts}",
    "Rows: " + ", ".join(f"{t} {n:,}" for t, n in row_counts.items()),
]
if missing:
    lines.append("Missing tables: " + ", ".join(missing))
lines += [
    "",
    f"{'table':<{table_w}}  {'check':<{check_w}}  {'rows failing':>12}  {'% of rows':>9}",
    f"{'-' * table_w}  {'-' * check_w}  {'-' * 12}  {'-' * 9}",
]
for r in results:
    lines.append(f'{r["table"]:<{table_w}}  {r["id"] + " " + r["check"]:<{check_w}}  '
                 f'{fmt_failing(r):>12}  {fmt_pct(r):>9}')

n_fail = sum(1 for r in results if r["failing"])
n_err = sum(1 for r in results if r["failing"] is None)
lines += ["", f"{len(results)} checks listed: {n_fail} with failing rows, "
              f"{len(results) - n_fail - n_err} passed, {n_err} error or skipped."]

print("\n".join(lines))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Follow-up questions (Dec 11)
# 
# Questions raised by the first profiling run. Like the rest of the notebook, this section **only reads**: it reruns the stored query of a check to get **all** of its failing rows, not just the 5 samples.
# 
# **Before you run it:** run the whole notebook first, since these cells use the results of the checks above.
# 
# **Check numbers** refer to the numbers of the Dec 11 run (for example `2.27`). The cell below lists every check used here with its name, so you can confirm each number still points to the right check. If a number ever points to a different check (for example after new checks are added), that question stops with a clear message instead of answering from the wrong check.
# 
# Each question saves a short plain-text answer, and the last cell prints all of them together, ready to paste into chat.

# CELL ********************

import traceback
from collections import Counter, defaultdict

RESULTS_BY_ID = {r["id"]: r for r in results}

# Part of the name each check had in the Dec 11 run, to catch shifted numbers.
# 1.01, 1.02 and 3.01 are not listed: they depend on which columns failed, so their names are only printed.
EXPECTED_NAMES = {
    "2.27": "likely duplicate stay",
    "7.13": "no service transfer rows",
    "4.01": "discharge before admission",
    "4.08": "more than 1 year",
    "4.10": "no readable left_ed_datetime",
    "4.12": "left ED before decision",
    "5.04": "alc_los_days greater than total_los_days",
    "6.06": "discharge_disposition not in",
    "4.02": "discharge date outside",
    "4.05": "age_at_admission below 0",
    "4.13": "left ED after discharge",
    "5.02": "acute_los_days + alc_los_days",
    "5.12": "scu_hours longer than the whole stay",
    "7.06": "SCU visit starts before admission",
    "7.07": "SCU visit ends after discharge",
    "7.09": "scu_hours differs",
    "7.10": "transfer before admission",
    "7.11": "transfer after discharge",
    "7.14": "no ALC (service 99) transfer",
    "7.16": "differs from days after the ALC transfer",
    "7.17": "intervention date outside the stay",
    "7.18": "after a stay that ended in death",
    "7.19": "previous stay was discharged",
}

ABSTRACT_ID_AS_INT = F.expr("try_cast(trim(cast(abstract_id AS STRING)) AS BIGINT)")


def id_order(cid):
    return tuple(int(p) for p in cid.split("."))


def get_check(cid):
    """The stored result of a check, after making sure the number still points to the expected check."""
    r = RESULTS_BY_ID.get(cid)
    if r is None:
        raise KeyError(f"check {cid} is not in this run")
    expected = EXPECTED_NAMES.get(cid)
    if expected and expected not in r["check"]:
        raise ValueError(f'check {cid} is now "{r["check"]}", expected a name with "{expected}": numbers have shifted')
    return r


def check_label(cid):
    r = RESULTS_BY_ID.get(cid)
    return f'{cid} {r["check"]}' if r else f"{cid} (not in this run)"


def failing_rows(cid):
    """All failing rows of a check, from its stored query."""
    return get_check(cid)["build"]()


def failing_abstracts(cid):
    """Distinct abstract_ids (as numbers) of the failing rows of a check."""
    df = failing_rows(cid)
    if "abstract_id" not in df.columns:
        raise ValueError(f"check {cid} is not on a table with abstract_id")
    return {r["a"] for r in df.select(ABSTRACT_ID_AS_INT.alias("a")).dropna().distinct().collect()}


answers = {1: [], 2: [], 3: [], 4: []}


def answer(q, line):
    """Print a line and keep it for the plain-text answers at the end."""
    answers[q].append(line)
    print(line)


def run_question(q, fn):
    """Run one question; an error is reported in its answer instead of stopping the notebook."""
    try:
        fn()
    except Exception as e:
        traceback.print_exc()
        answer(q, f"ERROR {type(e).__name__}: {str(e).strip().splitlines()[0][:300] if str(e).strip() else ''}")


print("Checks used in this section (number, table, name, rows failing in this run):")
used = sorted(set(EXPECTED_NAMES) | {"1.01", "1.02", "3.01"}, key=id_order)
for cid in used:
    r = RESULTS_BY_ID.get(cid)
    if r is None:
        print(f"  {cid}  NOT FOUND in this run")
        continue
    expected = EXPECTED_NAMES.get(cid)
    warn = "" if (not expected or expected in r["check"]) else f'   <-- WARNING: expected "{expected}"'
    failing = "-" if r["failing"] is None else f'{r["failing"]:,}'
    print(f'  {cid}  {r["table"]:<22} {r["check"]}: {failing}{warn}')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Question 1: duplicate stays and their child rows
# 
# **Question:** check 2.27 found 181 pairs of likely duplicate stays (same patient, site, admission date and discharge date, different `abstract_id`).
# - In each pair, how many of the copies have child rows (diagnosis, intervention, SCU, service transfer)?
# - Are the 181 abstracts with no service transfer rows (check 7.13) exactly one copy from each pair?
# - Is the copy with no child rows always the one with the higher `abstract_id`?
# 
# **How:** gets every abstract of check 2.27, groups them into their pairs, and marks, for each abstract, which of the 4 child tables have at least one row for it.
# - Interventions and SCU visits are optional (most stays have none), so for those tables "no copy has rows" is normal. Diagnosis and service transfer rows are expected on every abstract.
# - A pair is counted with "no child rows at all" when an abstract has no row in any of the 4 tables.
# 
# **Also sets the duplicate copies for question 2:** in each pair, the copy is every abstract except the original. The original is the lowest `abstract_id` that has child rows (or simply the lowest `abstract_id` if no member has any).


# CELL ********************

CHILD_SHORT = {"fact_diagnosis": "diagnosis", "fact_intervention": "intervention",
               "fact_scu": "SCU", "fact_service_transfer": "service transfer"}
DUPLICATE_COPIES = set()


def classify(group, has):
    """'every', 'some' or 'none' of the abstracts in a group have the property."""
    k = sum(1 for m in group.values() if has(m))
    return "every" if k == len(group) else ("none" if k == 0 else "some")


def q1():
    global DUPLICATE_COPIES
    pair_rows = failing_rows("2.27").select(
        "abstract_id",
        F.concat_ws("|", F.col("patient_id").cast("string"), F.col("institution_id").cast("string"),
                    F.col("admit_date").cast("string"), F.col("discharge_date").cast("string")).alias("pair_key"))
    for t, short in CHILD_SHORT.items():
        has_rows = typed[t].select("abstract_id").dropna().distinct().withColumn("has_" + t, F.lit(1))
        pair_rows = pair_rows.join(has_rows, "abstract_id", "left")

    groups = defaultdict(dict)                 # pair_key -> {abstract_id: {table: has rows}}
    for r in pair_rows.collect():
        m = {t: bool(r["has_" + t]) for t in CHILD_SHORT}
        m["any"] = any(m.values())
        groups[r["pair_key"]][r["abstract_id"]] = m
    members = {a for g in groups.values() for a in g}
    sizes = Counter(len(g) for g in groups.values())
    size_text = ", ".join(f"{n:,} with {k} abstracts" for k, n in sorted(sizes.items()))
    answer(1, f"2.27: {len(groups):,} groups ({size_text}), {len(members):,} abstracts in all.")

    answer(1, "Copies with child rows, per child table (groups where every / only some / no copy has rows):")
    for t, short in CHILD_SHORT.items():
        c = Counter(classify(g, lambda m, t=t: m[t]) for g in groups.values())
        answer(1, f"  {short:<17} every copy {c['every']:>4,} | only some {c['some']:>4,} | none {c['none']:>4,}")
    c = Counter(classify(g, lambda m: m["any"]) for g in groups.values())
    answer(1, f"  {'any child table':<17} every copy {c['every']:>4,} | only some {c['some']:>4,} | none {c['none']:>4,}")

    no_transfer = failing_abstracts("7.13")
    per_group = Counter(sum(1 for a in g if a in no_transfer) for g in groups.values())
    outside = no_transfer - members
    more_than_one = sum(v for k, v in per_group.items() if k > 1)
    answer(1, f"7.13: {len(no_transfer):,} abstracts with no service transfer rows; "
              f"{len(no_transfer & members):,} are in a 2.27 group, {len(outside):,} are not.")
    answer(1, f"  Groups with exactly one of them: {per_group.get(1, 0):,} of {len(groups):,} "
              f"(none: {per_group.get(0, 0):,}, more than one: {more_than_one:,}).")
    exactly_one_each = (per_group.get(1, 0) == len(groups) and not outside)
    answer(1, "  -> " + ("YES: the 7.13 abstracts are exactly one copy from each group."
                         if exactly_one_each else "NO: the 7.13 abstracts are not exactly one copy per group."))

    higher = lower = middle = 0
    for g in groups.values():
        empty = [a for a, m in g.items() if not m["any"]]
        if len(empty) == 1 and len(g) >= 2:
            if empty[0] == max(g):
                higher += 1
            elif empty[0] == min(g):
                lower += 1
            else:
                middle += 1
    n_one_empty = higher + lower + middle
    answer(1, f"Groups where exactly one copy has no child rows at all: {n_one_empty:,} of {len(groups):,}. "
              f"That copy has the higher abstract_id in {higher:,}, the lower in {lower:,}"
              + (f", a middle one (group of 3 or more) in {middle:,}" if middle else "") + ".")
    answer(1, "  -> " + ("YES: the copy with no child rows is always the higher abstract_id."
                         if n_one_empty == len(groups) and higher == n_one_empty
                         else "NO: not always (see counts above)."))

    copies = set()
    for g in groups.values():
        with_children = sorted(a for a, m in g.items() if m["any"])
        original = with_children[0] if with_children else min(g)
        copies |= set(g) - {original}
    DUPLICATE_COPIES = copies
    answer(1, f"Duplicate copies used in group A (question 2): {len(copies):,} abstracts.")


run_question(1, q1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Question 2: overlap between "likely real" and "to review" checks
# 
# **Question:** for each check in group B (to review), how many of its failing abstracts are also in group A (likely real problems), and how many are not?
# 
# | Group | Checks |
# |---|---|
# | A: likely real problems | 1.01, 1.02, 3.01, 4.01, 4.08, 5.04, 6.06, 4.10, 4.12, and the duplicate copies from question 1 |
# | B: to review | 4.02, 4.05, 4.13, 5.02, 5.12, 7.06, 7.07, 7.09, 7.10, 7.11, 7.14, 7.16, 7.17, 7.18, 7.19 |
# 
# **How:** for each check, the distinct `abstract_id`s of its failing rows. A check on a child table (SCU, service transfer, intervention) counts the abstracts its rows belong to. Group A is the union of all its checks. For each B check it also shows which A checks it overlaps with most, which hints at the cause (for example, SCU visits after discharge caused by a discharge date that was typed wrong).
# 
# **Why:** if a "to review" check fails only on abstracts that already have a real error, it is a side effect of that error and needs no separate rule in silver. What is left over is what still needs a decision.


# CELL ********************

GROUP_A = ["1.01", "1.02", "3.01", "4.01", "4.08", "5.04", "6.06", "4.10", "4.12"]
GROUP_B = ["4.02", "4.05", "4.13", "5.02", "5.12", "7.06", "7.07", "7.09", "7.10", "7.11",
           "7.14", "7.16", "7.17", "7.18", "7.19"]
A_SETS, B_SETS, GROUP_A_IDS = {}, {}, set()


def q2():
    global GROUP_A_IDS
    answer(2, "Group A:")
    for cid in GROUP_A:
        try:
            A_SETS[cid] = failing_abstracts(cid)
            answer(2, f"  {check_label(cid)}: {len(A_SETS[cid]):,} abstracts")
        except Exception as e:
            answer(2, f"  {cid}: left out of group A ({type(e).__name__}: {str(e)[:150]})")
    A_SETS["dup copies"] = DUPLICATE_COPIES
    answer(2, f"  duplicate copies (question 1): {len(DUPLICATE_COPIES):,} abstracts")
    GROUP_A_IDS = set().union(*A_SETS.values())
    answer(2, f"  Group A in all: {len(GROUP_A_IDS):,} distinct abstracts")

    answer(2, "Group B (abstracts failing | also in A | not in A | A checks overlapping most):")
    for cid in GROUP_B:
        try:
            b = failing_abstracts(cid)
        except Exception as e:
            answer(2, f"  {cid}: could not run ({type(e).__name__}: {str(e)[:150]})")
            continue
        B_SETS[cid] = b
        in_a = b & GROUP_A_IDS
        top = sorted(((len(b & s), k) for k, s in A_SETS.items() if b & s), reverse=True)[:3]
        top_text = ", ".join(f"{k} ({n:,})" for n, k in top) or "-"
        answer(2, f"  {check_label(cid)}: {len(b):,} | {len(in_a):,} | {len(b - in_a):,} | {top_text}")


run_question(2, q2)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Question 3: how big is the gap, for group B rows not in group A?
# 
# **Question:** for the failing rows of each group B check whose abstract is **not** in group A, how far off are they?
# 
# **How:** for each check, one gap measure in the unit that fits it (shown with its sign, so you can see the direction):
# 
# | Check | Gap |
# |---|---|
# | 4.02 discharge date outside the fiscal years | days from the nearest edge of the window (negative = before `fy_start`) |
# | 4.05 age below 0 or above 120 | years outside 0 to 120 (negative = below 0) |
# | 4.13 left ED after discharge | left ED minus discharge, hours |
# | 5.02 acute + ALC is not total | acute + ALC minus total, days |
# | 5.12 SCU hours longer than the stay | SCU hours minus stay hours |
# | 7.06 SCU starts before admission | admission minus SCU start, hours |
# | 7.07 SCU ends after discharge | SCU end minus discharge, hours |
# | 7.09 SCU hours do not match visits | SCU hours minus total visit hours |
# | 7.10 transfer before admission | admission minus transfer, hours |
# | 7.11 transfer after discharge | transfer minus discharge, hours |
# | 7.14 ALC days but no ALC transfer | the ALC days themselves (nothing to compare with) |
# | 7.16 ALC days do not match the ALC transfer | ALC days minus days after the ALC transfer |
# | 7.17 intervention outside the stay | days from the nearest stay date (negative = before admission) |
# | 7.18 admitted after a death | admission minus the discharge that ended in death, days |
# | 7.19 overlapping stays | previous discharge minus this admission, hours |
# 
# For each: rows, min, median, max, and counts by size of the gap (by its absolute value):
# - **hours:** under 1 hour, 1 to 24 hours, 24 to 48 hours, 48 hours or more, plus how many fall on the **same calendar date**
# - **days:** under 1 day (0), 1 day, 2 to 7 days, 8 to 30 days, over 30 days
# - **years:** 1 to 5, 6 to 20, over 20
# 
# **Why:** a gap of minutes is most likely a rounding or time-entry issue that silver can tolerate; a gap of days or years is a wrong date or value that must be flagged.


# CELL ********************

def hours_between(later, earlier):
    return (F.col(later).cast("long") - F.col(earlier).cast("long")) / 3600.0


# check -> (unit, what the gap is, gap expression, pair of columns for "same calendar date" or None)
GAP_SPECS = {
    "4.02": ("days", "days from nearest window edge (- = before fy_start)",
             lambda: F.when(F.col("discharge_date") < FY_START, -F.datediff(FY_START, F.col("discharge_date")))
                      .otherwise(F.datediff(F.col("discharge_date"), FY_END)), None),
    "4.05": ("years", "years outside 0 to 120 (- = below 0)",
             lambda: F.when(F.col("age_at_admission") < 0, F.col("age_at_admission"))
                      .otherwise(F.col("age_at_admission") - 120), None),
    "4.13": ("hours", "left ED minus discharge",
             lambda: hours_between("left_ed_datetime", "discharge_datetime"),
             ("left_ed_datetime", "discharge_datetime")),
    "5.02": ("days", "acute + ALC minus total",
             lambda: F.col("acute_los_days") + F.col("alc_los_days") - F.col("total_los_days"), None),
    "5.12": ("hours", "scu_hours minus stay hours",
             lambda: F.col("scu_hours") - hours_between("discharge_datetime", "admit_datetime"), None),
    "7.06": ("hours", "admission minus SCU start",
             lambda: hours_between("admit_datetime", "scu_admit_datetime"),
             ("admit_datetime", "scu_admit_datetime")),
    "7.07": ("hours", "SCU end minus discharge",
             lambda: hours_between("scu_discharge_datetime", "discharge_datetime"),
             ("scu_discharge_datetime", "discharge_datetime")),
    "7.09": ("hours", "scu_hours minus total SCU visit hours",
             lambda: F.col("scu_hours") - F.coalesce(F.col("visit_hours"), F.lit(0.0)), None),
    "7.10": ("hours", "admission minus transfer",
             lambda: hours_between("admit_datetime", "transfer_datetime"),
             ("admit_datetime", "transfer_datetime")),
    "7.11": ("hours", "transfer minus discharge",
             lambda: hours_between("transfer_datetime", "discharge_datetime"),
             ("transfer_datetime", "discharge_datetime")),
    "7.14": ("days", "alc_los_days (no ALC transfer to compare with)",
             lambda: F.col("alc_los_days"), None),
    "7.16": ("days", "alc_los_days minus days after the ALC transfer",
             lambda: F.col("alc_los_days") - F.col("alc_days_calc"), None),
    "7.17": ("days", "days from nearest stay date (- = before admission)",
             lambda: F.when(F.col("intervention_date") < F.col("admit_date"),
                            F.datediff(F.col("intervention_date"), F.col("admit_date")))
                      .otherwise(F.datediff(F.col("intervention_date"), F.col("discharge_date"))), None),
    "7.18": ("days", "admission minus the discharge that ended in death",
             lambda: hours_between("admit_datetime", "_death_dt") / 24.0, None),
    "7.19": ("hours", "previous discharge minus this admission",
             lambda: hours_between("_prev_dis", "admit_datetime"), ("_prev_dis", "admit_datetime")),
}

# label, lower bound (inclusive), upper bound (exclusive), on the absolute gap
BUCKETS = {
    "hours": [("under 1 h", 0, 1), ("1-24 h", 1, 24), ("24-48 h", 24, 48), ("48 h+", 48, None)],
    "days": [("0 d", 0, 1), ("1 d", 1, 2), ("2-7 d", 2, 8), ("8-30 d", 8, 31), ("over 30 d", 31, None)],
    "years": [("1-5 y", 0, 6), ("6-20 y", 6, 21), ("over 20 y", 21, None)],
}


def num(v):
    if v is None:
        return "-"
    return f"{v:,.0f}" if float(v).is_integer() else f"{v:,.2f}"


def q3():
    a_df = spark.createDataFrame([(i,) for i in sorted(GROUP_A_IDS)], "_aid bigint")
    answer(3, f"Group B rows whose abstract is not in group A ({len(GROUP_A_IDS):,} group A abstracts):")
    for cid in GROUP_B:
        spec = GAP_SPECS.get(cid)
        try:
            if spec is None:
                raise KeyError(f"no gap measure defined for {cid}")
            unit, what, gap, same_pair = spec
            rows = (failing_rows(cid).withColumn("_aid", ABSTRACT_ID_AS_INT)
                    .join(a_df, "_aid", "left_anti")
                    .withColumn("_gap", gap()))
            gap_abs = F.abs(F.col("_gap"))
            aggs = [F.count(F.lit(1)).alias("rows"), F.min("_gap").alias("min"),
                    F.expr("percentile(_gap, 0.5)").alias("median"), F.max("_gap").alias("max")]
            for label, lo, hi in BUCKETS[unit]:
                cond = gap_abs >= lo if hi is None else (gap_abs >= lo) & (gap_abs < hi)
                aggs.append(F.sum(cond.cast("int")).alias(label))
            if same_pair:
                aggs.append(F.sum((F.to_date(same_pair[0]) == F.to_date(same_pair[1])).cast("int")).alias("same date"))
            s = rows.agg(*aggs).first()
        except Exception as e:
            answer(3, f"  {cid}: could not run ({type(e).__name__}: {str(e)[:150]})")
            continue

        if not s["rows"]:
            answer(3, f"  {check_label(cid)}: 0 rows outside group A")
            continue
        buckets = " | ".join(f"{label} {s[label] or 0:,}" for label, _, _ in BUCKETS[unit])
        same = f" | same calendar date {s['same date'] or 0:,}" if same_pair else ""
        answer(3, f"  {check_label(cid)}: {s['rows']:,} rows")
        answer(3, f"      gap in {unit} ({what}): min {num(s['min'])}, median {num(s['median'])}, max {num(s['max'])}")
        answer(3, f"      {buckets}{same}")


run_question(3, q3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Question 4: full rows for checks 4.02, 7.18 and 7.19
# 
# **Question:** show the full rows (`fact_discharge` plus their child rows) for the abstracts failing 4.02 (discharge date outside the fiscal years), 7.18 (admitted after a stay that ended in death) and 7.19 (admitted before the previous stay was discharged).
# 
# **How:** rows are shown exactly as stored in bronze (raw text, not trimmed or cast), with `show()` so the output is plain text.
# - For 4.02, the failing abstracts themselves.
# - For 7.18 and 7.19, **every stay of the same patients**, because the problem is between two stays: the death stay or the earlier overlapping stay is shown too. The `flag` column marks the abstracts that failed the check.
# - Then the rows of the 4 child tables for every abstract shown.
# - At most `max_abstracts_shown` failing abstracts per check (lowest `abstract_id` first), to keep the output readable. The answer says how many there are in all.

# CELL ********************

max_abstracts_shown = 25   # failing abstracts shown per check

RAW_AID = F.expr("try_cast(trim(abstract_id) AS BIGINT)")
RAW_PID = F.expr("try_cast(trim(patient_id) AS BIGINT)")


def show_full_rows(cid, with_patient_stays):
    ids = sorted(failing_abstracts(cid))
    shown = ids[:max_abstracts_shown]
    fd = raw["fact_discharge"].withColumn("_aid", RAW_AID).withColumn("_pid", RAW_PID)
    flagged = fd.filter(F.col("_aid").isin(shown))
    pids = [r["_pid"] for r in flagged.select("_pid").dropna().distinct().collect()]
    stays = fd.filter(F.col("_pid").isin(pids)) if with_patient_stays else flagged
    stays = stays.withColumn("flag", F.when(F.col("_aid").isin(shown), F.lit(cid)).otherwise(F.lit("")))
    all_ids = [r["_aid"] for r in stays.select("_aid").dropna().distinct().collect()]

    print("=" * 100)
    print(f"{check_label(cid)}: {len(ids):,} failing abstracts, showing {len(shown):,}"
          + (f" and all stays of their {len(pids):,} patients" if with_patient_stays else ""))
    print("=" * 100)
    print(f"\nfact_discharge ({stays.count():,} rows)")
    (stays.orderBy("_pid", "admit_datetime", "_aid")
          .select("flag", *COLUMNS["fact_discharge"])
          .show(n=10000, truncate=False))
    for t in CHILD_TABLES:
        seq = TABLE_KEY[t][1]
        child = raw[t].withColumn("_aid", RAW_AID).filter(F.col("_aid").isin(all_ids))
        n = child.count()
        print(f"{t} ({n:,} rows)")
        if n:
            (child.orderBy("_aid", F.expr(f"try_cast(trim({seq}) AS BIGINT)"))
                  .select(*COLUMNS[t]).show(n=10000, truncate=False))
    return ids, shown, pids


def q4():
    for cid, with_patients in [("4.02", False), ("7.18", True), ("7.19", True)]:
        try:
            ids, shown, pids = show_full_rows(cid, with_patients)
        except Exception as e:
            traceback.print_exc()
            answer(4, f"{cid}: could not run ({type(e).__name__}: {str(e)[:150]})")
            continue
        more = f" (first {len(shown)} shown)" if len(shown) < len(ids) else ""
        answer(4, f"{check_label(cid)}: {len(ids):,} abstracts, {len(pids):,} patients{more}; "
                  f"ids: {', '.join(str(i) for i in shown)}")


run_question(4, q4)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Answers in plain text
# 
# The short answers to the 4 questions, ready to copy and paste into chat. The full rows for question 4 are in that question's cell output above.

# CELL ********************

titles = {1: "Duplicates and child rows (2.27, 7.13)",
          2: "Overlap: group B vs group A",
          3: "Gap size for group B rows not in group A",
          4: "Full rows for 4.02, 7.18, 7.19"}
out = [f"nb_silver_profile follow-up (Dec 11) | schema {schema_name} | run {run_ts}"]
for q in sorted(answers):
    out += ["", f"Q{q}. {titles[q]}"]
    out += [f"  {line}" for line in answers[q]] or ["  (no answer: run the question's cell)"]
print("\n".join(out))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
