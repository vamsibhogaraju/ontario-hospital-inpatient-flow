"""
Step 3: turn the SPARCS summary into patterns the generator can use.

Reads  docs/sparcs_patterns.csv  (one row per APR DRG x severity, from sparcs_profile.py)
Writes generator/case_profile_sparcs.csv  (one row per case type x severity 1 to 4)
       docs/sparcs_mapping.csv            (which APR DRGs feed each case type, and why)

What is taken from SPARCS (real New York 2023 stays):
  - severity mix within each case type
  - how much longer stays get as severity rises (LOS ratio) and how spread out they are
  - age group mix and share female, by severity
  - share arriving through the emergency department
  - where patients go after discharge, and in-hospital death rate, by severity
What is NOT taken from SPARCS: the Ontario LEVELS (average LOS per case type, case mix shares,
ALC and readmission rates). Those stay calibrated to CIHI / Ontario benchmarks in case_types.csv.

Run (from the project folder):  python generator/build_case_profile.py
"""
import math
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
src = os.path.join(ROOT, "docs", "sparcs_patterns.csv")

sp = pd.read_csv(src, dtype={"drg": str})
sp["drg"] = sp["drg"].str.zfill(3)
sp["drg_n"] = sp["drg"].astype(int)
sp = sp[sp.sev.between(1, 4)].copy()            # drops 955/956 (severity 0, ungroupable)

# ---------------------------------------------------------------- case type -> APR DRGs
MAP = {
    1: (["560", "541", "542"], "Vaginal delivery (with or without minor procedure)"),
    2: (["540", "539"], "Caesarean with and without sterilization"),
    3: (["140"], "COPD"),
    4: (["194"], "Heart failure"),
    5: (["139"], "Other pneumonia"),
    6: (["326"], "Elective knee replacement (2023 APR version; old code 302)"),
    7: (["324"], "Elective hip replacement (2023 APR version; old code 301)"),
    8: (["308", "323"], "Hip and femur fracture repair, plus non-elective hip replacement"),
    9: (["045", "044"], "Stroke with infarction, plus intracranial hemorrhage"),
    10: (["190", "174"], "Acute MI, medical and with PCI"),
    11: (["720"], "Septicemia"),
    12: (["463"], "Kidney and urinary tract infections"),
    13: (["383"], "Cellulitis"),
    14: (["253", "241"], "GI hemorrhage, plus peptic ulcer"),
    15: (["201"], "Cardiac arrhythmia (closest match to atrial fibrillation)"),
    16: (["420"], "Diabetes"),
    17: (["042"], "Degenerative nervous system disorders (includes dementia)"),
    18: (["862"], "Other aftercare (where palliative care encounters group); death rate kept Ontario-specific"),
    19: (["469"], "Acute kidney injury"),
    20: (["203"], "Chest pain"),
    21: (["204"], "Syncope and collapse"),
    22: (["263"], "Cholecystectomy"),
    23: (["234", "233"], "Appendectomy, simple and complex"),
    24: (["247"], "Intestinal obstruction"),
    25: (["138"], "Bronchiolitis and RSV pneumonia"),
}
mapped = {d for drgs, _ in MAP.values() for d in drgs}


def excluded(n):
    """DRGs left out of the 'other' pools, with the reason."""
    if 580 <= n <= 640: return "newborn (own case type)"
    if 539 <= n <= 566: return "pregnancy (only births are modelled)"
    if 740 <= n <= 760: return "mental health (Ontario designated beds report to OMHRS, not DAD)"
    if n in (770, 772): return "addiction detox/left-AMA DRGs (mostly outside DAD in Ontario)"
    if n == 860: return "rehabilitation (Ontario reports to NRS, not DAD)"
    if n <= 11: return "transplant, ECMO, long ventilation (rare tertiary outliers)"
    return None


sp["excl"] = sp.drg_n.map(excluded)
pool_med = sp[(sp.medsurg == "Medical") & sp.excl.isna() & ~sp.drg.isin(mapped)]
pool_surg = sp[(sp.medsurg == "Surgical") & sp.excl.isna() & ~sp.drg.isin(mapped)]

SHARES = ["pct_age_0_17", "pct_age_18_29", "pct_age_30_49", "pct_age_50_69", "pct_age_70_plus"]
DISP = ["pct_home", "pct_home_care", "pct_nursing_rehab", "pct_died", "pct_transfer", "pct_left_ama", "pct_hospice"]


def row_sigma(r):
    """Spread of LOS inside one DRG x severity row, as a lognormal sigma."""
    s1 = math.log(max(r.los_p75, 1) / max(r.los_p25, 1)) / 1.349
    s2 = math.log(max(r.los_p90, 1) / max(r.los_p10, 1)) / 2.563
    return min(0.95, max(0.30, (s1 + s2) / 2))


def profile(rows):
    rows = rows.copy()
    rows["sigma"] = rows.apply(row_sigma, axis=1)
    total = rows.stays.sum()
    case_mean = (rows.los_mean * rows.stays).sum() / total
    case_sigma = (rows.sigma * rows.stays).sum() / total
    out = []
    for sev in (1, 2, 3, 4):
        g = rows[rows.sev == sev]
        n = g.stays.sum()
        if n == 0:
            continue
        w = g.stays / n
        rec = dict(sev=sev, sparcs_stays=int(n), sev_share=n / total,
                   los_ratio=(g.los_mean * w).sum() / case_mean,
                   los_median=(g.los_median * w).sum(), los_p90=(g.los_p90 * w).sum())
        sig = (g.sigma * w).sum()
        k = min(1.0, n / 300)                              # small cells lean on the case average
        rec["los_sigma"] = k * sig + (1 - k) * case_sigma
        for c in ["pct_female", "pct_via_ed"] + SHARES + DISP:
            rec[c] = (g[c] * w).sum()
        a = sum(rec[c] for c in SHARES)
        for c in SHARES:
            rec[c] /= a
        d = sum(rec[c] for c in DISP)
        for c in DISP:
            rec[c] /= d                                    # Court/Law Enforcement left out, rest rescaled
        out.append(rec)
    return out, total


prof_rows, map_rows = [], []
for cid in range(1, 28):
    if cid in MAP:
        drgs, note = MAP[cid]
        rows = sp[sp.drg.isin(drgs)]
    elif cid == 26:
        rows, drgs, note = pool_med, ["all other medical"], "All other medical APR DRGs (exclusions listed below)"
    else:
        rows, drgs, note = pool_surg, ["all other surgical"], "All other surgical APR DRGs (exclusions listed below)"
    recs, total = profile(rows)
    for r in recs:
        prof_rows.append(dict(case_id=cid, **r))
    map_rows.append(dict(case_id=cid, apr_drgs="|".join(drgs), sparcs_stays=int(total), note=note))

ex = sp[sp.excl.notna() & ~sp.drg.isin(mapped)].groupby("excl").agg(stays=("stays", "sum"), drgs=("drg", lambda s: "|".join(sorted(set(s))))).reset_index()
for r in ex.itertuples():
    map_rows.append(dict(case_id="excluded", apr_drgs=r.drgs, sparcs_stays=int(r.stays), note=r.excl))

prof = pd.DataFrame(prof_rows)
num = prof.select_dtypes("float").columns
prof[num] = prof[num].round(4)
prof.to_csv(os.path.join(HERE, "case_profile_sparcs.csv"), index=False)
pd.DataFrame(map_rows).to_csv(os.path.join(ROOT, "docs", "sparcs_mapping.csv"), index=False)
print(f"case_profile_sparcs.csv: {len(prof)} rows (27 case types x severity)")
print(f"SPARCS stays used: {int(prof.sparcs_stays.sum()):,} of {int(sp.stays.sum()):,}")
