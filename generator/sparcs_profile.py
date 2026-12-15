"""
Step 1: learn real patterns from NY SPARCS Hospital Inpatient Discharges (2023).

What it does:
  Reads the big SPARCS CSV (about 2.1 million rows) and writes ONE small summary file
  with real patterns per case type (APR DRG) and severity:
    - how many stays
    - length of stay spread (mean, median, 10th/25th/75th/90th percentiles)
    - share admitted as emergency, share through the ED
    - share female, age group mix
    - where patients went after discharge (home, home care, nursing facility, died, transfer)

How to run (in VS Code terminal, from the project folder):
  pip install pandas
  python generator/sparcs_profile.py "data/raw/Hospital_Inpatient_Discharges_(SPARCS_De-Identified)__2023_20261206.csv"

Output:
  docs/sparcs_patterns.csv  (small, safe to share and to put on GitHub)
"""
import os
import re
import sys

import pandas as pd

src = sys.argv[1] if len(sys.argv) > 1 else os.path.join("data", "raw", "Hospital_Inpatient_Discharges_(SPARCS_De-Identified)__2023_20261206.csv")
out = os.path.join("docs", "sparcs_patterns.csv")
os.makedirs("docs", exist_ok=True)


def clean(name):
    return re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")


# Read only the columns we need (keeps memory low). Column names are matched loosely.
header = [clean(c) for c in pd.read_csv(src, nrows=0).columns]
wanted = {
    "age": ["age_group"],
    "sex": ["gender"],
    "los": ["length_of_stay"],
    "adm_type": ["type_of_admission"],
    "disp": ["patient_disposition"],
    "drg": ["apr_drg_code"],
    "drg_desc": ["apr_drg_description"],
    "sev": ["apr_severity_of_illness_code"],
    "medsurg": ["apr_medical_surgical_description"],
    "ed": ["emergency_department_indicator"],
    "cost": ["total_costs"],
}
cols = {}
for key, options in wanted.items():
    hit = [h for h in header if h in options]
    if not hit:
        sys.exit(f"Could not find a column for '{key}'. Columns in file: {header}")
    cols[key] = hit[0]

raw_names = pd.read_csv(src, nrows=0).columns
name_map = {clean(c): c for c in raw_names}
df = pd.read_csv(src, usecols=[name_map[c] for c in cols.values()], dtype=str, low_memory=False)
df.columns = [clean(c) for c in df.columns]
df = df.rename(columns={v: k for k, v in cols.items()})
print(f"Loaded {len(df):,} rows")

# Length of stay: '120 +' becomes 120
df["los"] = pd.to_numeric(df["los"].str.replace("+", "", regex=False).str.strip(), errors="coerce")
df["cost"] = pd.to_numeric(df["cost"].str.replace(r"[$,]", "", regex=True), errors="coerce")
df = df.dropna(subset=["los", "drg"])

disp = df["disp"].str.lower().fillna("")
df["d_home"] = disp.str.contains("home or self care").astype(int)
df["d_home_care"] = disp.str.contains("home w/ home health|home health").astype(int)
df["d_nursing"] = disp.str.contains("skilled nursing|nursing facility|inpatient rehab|long term care|intermediate care|custodial|swing bed").astype(int)
df["d_died"] = disp.str.contains("expired").astype(int)
df["d_transfer"] = disp.str.contains("short-term hospital|another type|federal health|critical access|psychiatric|cancer center|children").astype(int)
df["d_left_ama"] = disp.str.contains("left against").astype(int)
df["d_hospice"] = disp.str.contains("hospice").astype(int)

df["emergency"] = df["adm_type"].str.lower().isin(["emergency", "urgent", "trauma"]).astype(int)
df["via_ed"] = (df["ed"].str.upper() == "Y").astype(int)
df["female"] = (df["sex"].str.upper() == "F").astype(int)
for g in ["0 to 17", "18 to 29", "30 to 49", "50 to 69", "70 or Older"]:
    df["age_" + clean(g)] = (df["age"] == g).astype(int)


def q(p):
    return lambda s: s.quantile(p)


grp = df.groupby(["drg", "drg_desc", "sev", "medsurg"], dropna=False)
summary = grp.agg(
    stays=("los", "size"),
    los_mean=("los", "mean"), los_p10=("los", q(0.10)), los_p25=("los", q(0.25)),
    los_median=("los", "median"), los_p75=("los", q(0.75)), los_p90=("los", q(0.90)),
    pct_emergency=("emergency", "mean"), pct_via_ed=("via_ed", "mean"), pct_female=("female", "mean"),
    pct_age_0_17=("age_0_to_17", "mean"), pct_age_18_29=("age_18_to_29", "mean"),
    pct_age_30_49=("age_30_to_49", "mean"), pct_age_50_69=("age_50_to_69", "mean"),
    pct_age_70_plus=("age_70_or_older", "mean"),
    pct_home=("d_home", "mean"), pct_home_care=("d_home_care", "mean"), pct_nursing_rehab=("d_nursing", "mean"),
    pct_died=("d_died", "mean"), pct_transfer=("d_transfer", "mean"), pct_left_ama=("d_left_ama", "mean"),
    pct_hospice=("d_hospice", "mean"), cost_median=("cost", "median"),
).reset_index()

# Keep groups with enough stays to be reliable
summary = summary[summary.stays >= 30].sort_values("stays", ascending=False)
summary = summary.round(3)
summary.to_csv(out, index=False)
print(f"Wrote {out}: {len(summary):,} rows (case type x severity)")
print("Upload this file to the chat with Claude.")
