"""
Synthetic DAD-format data generator: Ontario hospital network (fictional "Regional Health Network").

Structure follows CIHI Discharge Abstract Database (DAD) fields.
Levels are calibrated to public CIHI / Ontario benchmarks (see docs/benchmarks.csv),
and every case-type parameter is listed with its source in generator/case_types.csv.

Run:  python generate_dad.py           (writes CSVs to ../data and ../validation)
Same seed = same data, every time.
"""
import datetime as dt
import math
import os

import numpy as np
import pandas as pd

from reference_codes import (DX_DESC, POOL_MED, POOL_SURG, COMORBID_POOL, COMPLICATIONS,
                             SURG_COMPLICATION, CCI_DESC, SERVICES, SERVICE_ID, DISPOSITIONS,
                             SITES, SITE_CASE_FACTOR, SITE_FSA, HOLIDAYS)

SEED = 2026
rng = np.random.default_rng(SEED)

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(HERE, "..", "data")
VAL_DIR = os.path.join(HERE, "..", "validation")
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(VAL_DIR, exist_ok=True)

# Reporting window: two Ontario fiscal years (April to March), selected by DISCHARGE date like DAD.
FY_START = dt.date(2024, 4, 1)
FY_END = dt.date(2026, 3, 31)
GEN_START = dt.date(2024, 1, 15)          # start earlier so long stays discharged in April exist
ANNUAL_STAYS = 28000                       # non-newborn discharges per year, whole network (assumption)
TICK = dt.timedelta

ct = pd.read_csv(os.path.join(HERE, "case_types.csv"))
CASES = {int(r.case_id): r for r in ct.itertuples(index=False)}
NEWBORN_CASE = 28

# Real patterns from NY SPARCS 2023, one row per case type x severity (built by build_case_profile.py).
# Ontario LEVELS come from case_types.csv; SPARCS gives the SHAPE around those levels.
_pf = pd.read_csv(os.path.join(HERE, "case_profile_sparcs.csv"))
PROF = {cid: {int(r.sev): r for r in g.itertuples(index=False)} for cid, g in _pf.groupby("case_id")}
SEV_LIST = {cid: sorted(p) for cid, p in PROF.items()}
SEV_P = {cid: np.array([PROF[cid][s].sev_share for s in SEV_LIST[cid]]) / sum(PROF[cid][s].sev_share for s in SEV_LIST[cid])
         for cid in PROF}


def case_avg(cid, field):
    return float(sum(getattr(PROF[cid][s], field) * p for s, p in zip(SEV_LIST[cid], SEV_P[cid])))


AVG_NURSING = {cid: case_avg(cid, "pct_nursing_rehab") for cid in PROF}
AVG_EOL = {cid: case_avg(cid, "pct_died") + case_avg(cid, "pct_hospice") for cid in PROF}
SCU_W = {1: 0.4, 2: 0.7, 3: 1.3, 4: 2.8}            # ICU use rises with severity (assumption)
AVG_SCU_W = {cid: float(sum(SCU_W[s] * p for s, p in zip(SEV_LIST[cid], SEV_P[cid]))) for cid in PROF}
AGE_BANDS = [(0, 18), (18, 30), (30, 50), (50, 70), (70, None)]
BAND_COLS = ["pct_age_0_17", "pct_age_18_29", "pct_age_30_49", "pct_age_50_69", "pct_age_70_plus"]
# Severity -> how many pre-admit comorbidities (diagnosis type 1) get coded, which drives the CMG+ style level
SEV_TYPE1 = {1: [0.85, 0.15, 0, 0, 0], 2: [0.15, 0.65, 0.2, 0, 0], 3: [0, 0.2, 0.5, 0.25, 0.05],
             4: [0, 0, 0.15, 0.45, 0.4]}

SITE = {s[0]: dict(zip(["id", "code", "name", "setting", "peer_group", "share", "los_f", "alc_f", "board_f"], s))
        for s in SITES}

# ------------------------------------------------------------------ day weights (seasonality)
DAYS = [GEN_START + TICK(days=i) for i in range((FY_END - GEN_START).days + 1)]


def winter(d):
    """1 in mid-January, -1 in mid-July."""
    return math.cos(2 * math.pi * (d.timetuple().tm_yday - 15) / 365.25)


URGENT_DOW = [1.08, 1.03, 1.00, 1.00, 1.00, 0.92, 0.90]


def w_urgent(d, amp):
    return (1 + amp * winter(d)) * URGENT_DOW[d.weekday()]


def w_elective(d):
    if d.weekday() >= 5 or d in HOLIDAYS:
        return 0.02
    w = 1.0
    if (d.month == 12 and d.day >= 22) or (d.month == 1 and d.day <= 2):
        w *= 0.3
    if d.month in (7, 8):
        w *= 0.85
    return w


def norm(w):
    w = np.array(w, dtype=float)
    return w / w.sum()


P_URG_RESP = norm([w_urgent(d, 0.35) for d in DAYS])
P_URG = norm([w_urgent(d, 0.10) for d in DAYS])
P_ELECT = norm([w_elective(d) for d in DAYS])
P_BIRTH = norm([1 + 0.04 * -winter(d) for d in DAYS])

ED_HOUR_W = norm([2, 1.5, 1.2, 1, 1, 1, 1.5, 2.5, 4, 5.5, 6.5, 7, 7, 7, 7, 7, 7, 7, 6.5, 6, 5.5, 5, 4, 3])

# ------------------------------------------------------------------ helpers


def lognorm_mean1(sigma):
    """Lognormal noise with mean 1."""
    return math.exp(sigma * rng.standard_normal() - sigma * sigma / 2)


def trunc_normal(mean, sd, lo, hi):
    for _ in range(50):
        x = rng.normal(mean, sd)
        if lo <= x <= hi:
            return x
    return min(max(mean, lo), hi)


def age_factor(age, group):
    if group == "Medical":
        return 0.7 if age < 18 else 0.9 if age < 65 else 1.05 if age < 80 else 1.2
    if group == "Surgical":
        return 0.9 if age < 65 else 1.05 if age < 80 else 1.25
    return 1.0


def comorbid_lambda(age, group):
    base = 0.2 + max(0.0, age - 20) / 25
    return {"Medical": base, "Surgical": 0.6 * base, "Obstetric": 0.2}.get(group, 0.1)


def pick(codes, first_weight=0.6):
    codes = codes.split("|")
    if len(codes) == 1:
        return codes[0]
    w = [first_weight] + [(1 - first_weight) / (len(codes) - 1)] * (len(codes) - 1)
    return codes[rng.choice(len(codes), p=w)]


def fiscal_year(d):
    return f"FY{d.year}-{str(d.year + 1)[2:]}" if d.month >= 4 else f"FY{d.year - 1}-{str(d.year)[2:]}"


def pick_sev(cid):
    return int(rng.choice(SEV_LIST[cid], p=SEV_P[cid]))


def sample_age(c, pr):
    """Age from the SPARCS age-group mix for this case type and severity."""
    if c.age_max < 18:                                   # infant-only case types keep their own age shape
        return trunc_normal(c.age_mean, c.age_sd, c.age_min, c.age_max)
    # only age groups that fit this case type's age range (e.g. no children with hip fracture)
    w = [getattr(pr, b) if max(lo, c.age_min) < min(hi or 200, c.age_max + 1) else 0.0
         for b, (lo, hi) in zip(BAND_COLS, AGE_BANDS)]
    if sum(w) == 0:
        return trunc_normal(c.age_mean, c.age_sd, c.age_min, c.age_max)
    band = int(rng.choice(5, p=norm(w)))
    lo, hi = AGE_BANDS[band]
    if hi is None:
        return trunc_normal(max(c.age_mean, 78), 9, max(70, c.age_min), c.age_max)
    return min(rng.uniform(max(lo, c.age_min), min(hi, c.age_max + 1)), c.age_max)


def age_adj(age, group):
    """Age effect on LOS on top of severity (milder than before, since severity carries most of it)."""
    return 1 + 0.5 * (age_factor(age, group) - 1)


# Mean LOS multiplier per case, so per-case averages stay at the CIHI-calibrated level.
def _mult_norm():
    out = {}
    for cid, c in CASES.items():
        m = []
        for _ in range(3000):
            s = pick_sev(cid)
            a = sample_age(c, PROF[cid][s])
            m.append(age_adj(a, c.case_group))
        out[cid] = float(np.mean(m))
    return out


MULT_NORM = _mult_norm()

# ------------------------------------------------------------------ patients
patients = []          # rows for dim_patient
_hcn_used = set()


def new_patient(site_id, age, sex, ref_date):
    pid = len(patients) + 1
    if rng.random() < 0.82:
        fsa_list = SITE_FSA[site_id]
    else:
        other = rng.choice([s for s in SITE_FSA if s != site_id])
        fsa_list = SITE_FSA[int(other)]
    fsa, quint = fsa_list[rng.integers(len(fsa_list))]
    days_old = int(age * 365.25) + int(rng.integers(0, 365))
    if age < 1:
        days_old = int(age * 365.25)
    birth = ref_date - TICK(days=days_old)
    while True:
        h = "".join(rng.choice(list("0123456789abcdef"), 12))
        if h not in _hcn_used:
            _hcn_used.add(h)
            break
    patients.append(dict(patient_id=pid, hcn_hash=h, sex=sex, birth_date=birth,
                         postal_fsa=fsa, income_quintile=quint, home_site_id=site_id))
    return pid


def age_on(pid, d):
    b = patients[pid - 1]["birth_date"]
    return d.year - b.year - ((d.month, d.day) < (b.month, b.day))


# ------------------------------------------------------------------ discharge destination (patients who leave alive, no ALC)
NURSING_SPLIT = [("30", 0.40), ("04", 0.35), ("10", 0.15), ("40", 0.10)]   # Ontario stand-ins for US post-acute care


def live_disposition(pr, age):
    """SPARCS destination mix for this case type and severity, translated to DAD codes.
    US skilled-nursing discharges are scaled down (0.6) because in Ontario much of that flow waits as ALC."""
    nursing = pr.pct_nursing_rehab * 0.6 * (0.3 if age < 50 else 1.0)
    opts = [("05", pr.pct_home), ("04", pr.pct_home_care), ("10", pr.pct_transfer),
            ("62", pr.pct_left_ama), ("30", pr.pct_hospice * 0.5)]
    opts += [(code, nursing * w) for code, w in NURSING_SPLIT]
    codes = [o[0] for o in opts]
    return codes[int(rng.choice(len(codes), p=norm([o[1] for o in opts])))]


# ------------------------------------------------------------------ stay builder
stays, diagnoses, interventions, scus, transfers = [], [], [], [], []
_tmp_id = [0]


def build_stay(case_id, site_id, admit_date, urgent, patient_id=None, readmission=False):
    """Create one inpatient stay (one DAD abstract). Returns the stay dict."""
    c = CASES[case_id]
    group = c.case_group
    _tmp_id[0] += 1
    sid = _tmp_id[0]

    # ---- severity (latent, from the SPARCS severity mix) drives age, LOS, comorbidities, outcomes
    sev = pick_sev(case_id)
    pr = PROF[case_id][sev]

    # ---- patient
    if patient_id is None:
        age_f = sample_age(c, pr)
        sex = "F" if rng.random() < pr.pct_female else "M"
    else:
        age_f = age_on(patient_id, admit_date)
        sex = patients[patient_id - 1]["sex"]

    # ---- most responsible diagnosis, service, principal intervention
    service = c.service
    cci = None
    if c.mrdx_codes == "POOL_MED":
        ok = [(code, w) for code, w, amin in POOL_MED if age_f >= amin] or [("R10.4", 1)]
        mrdx = ok[rng.choice(len(ok), p=norm([w for _, w in ok]))][0]
    elif c.mrdx_codes == "POOL_SURG":
        opts = [p for p in POOL_SURG if (p[3] is None and sex == "M") or (p[3] is True and sex == "F") or p[3] is False]
        if patient_id is None and not opts:
            opts = POOL_SURG
        mrdx, cci, service, rule = opts[rng.integers(len(opts))]
        if patient_id is None:
            sex = "F" if rule is True else "M" if rule is None else sex
    else:
        mrdx = pick(c.mrdx_codes)
        if isinstance(c.cci_codes, str) and c.cci_codes and rng.random() < c.cci_prob:
            cci = pick(c.cci_codes, 0.72)

    if patient_id is None:
        patient_id = new_patient(site_id, age_f, sex, admit_date)
    age = int(age_f) if age_f >= 1 else 0

    # heart attack: PCI only at the teaching site; other sites often transfer out
    transfer_out = False
    if case_id == 10 and site_id != 1:
        cci = None
        transfer_out = rng.random() < 0.40

    # ---- secondary diagnoses (pre-admit comorbidities)
    dx = [(mrdx, "M")]
    n_t1 = int(rng.choice(5, p=SEV_TYPE1[sev]))                    # comorbidities that affect care (type 1)
    if group == "Obstetric":
        n_t1 = min(n_t1, 1)
    n_t3 = min(6, rng.poisson(comorbid_lambda(age_f, group) * 0.6))  # other coded conditions (type 3)
    n_com = min(8, n_t1 + n_t3)
    if n_com:
        pool = [(code, w + (w75 if age >= 75 else 0)) for code, w, w75 in COMORBID_POOL
                if code[:3] != mrdx[:3]]
        codes = [p[0] for p in pool]
        chosen = rng.choice(len(codes), size=min(n_com, len(codes)), replace=False, p=norm([p[1] for p in pool]))
        for k, i in enumerate(chosen):
            dx.append((codes[i], "1" if k < n_t1 else "3"))
    if group == "Obstetric":
        dx.append(("Z37.0", "3"))

    # ---- length of stay (acute part)
    mult = pr.los_ratio * age_adj(age_f, group) / MULT_NORM[case_id]
    story = 1.0
    if site_id == 3 and case_id in (3, 4, 5):            # planted pattern: discharge delays at Community Hospital East medicine
        story = 1.18
    acute_days = (c.mean_acute_los * c.los_calibration * mult * SITE[site_id]["los_f"] * story
                  * lognorm_mean1(pr.los_sigma))
    if rng.random() < 0.02:                              # long-stay outliers
        acute_days *= 2.5
    if transfer_out:
        acute_days = rng.uniform(0.6, 2.2)

    # post-admission complications (type 2) add days
    if group in ("Medical", "Surgical"):
        p_comp = min(0.25, 0.01 + 0.012 * acute_days)
        if rng.random() < p_comp:
            comp = rng.choice(COMPLICATIONS)
            if comp not in [d for d, _ in dx]:
                dx.append((str(comp), "2"))
                acute_days += rng.uniform(3, 7)
        if group == "Surgical" and cci and rng.random() < 0.03:
            dx.append((SURG_COMPLICATION, "2"))
            acute_days += rng.uniform(2, 6)
    acute_days = max(acute_days, 0.35)
    level = min(4, sum(1 for _, t in dx if t in ("1", "2")))

    # ---- special care unit
    p_scu = c.scu_prob * SCU_W[sev] / AVG_SCU_W[case_id] * (1.2 if site_id == 1 else 0.8 if site_id == 4 else 1.0)
    has_scu = rng.random() < min(0.95, p_scu)

    # ---- ALC: Ontario level from case_types.csv, shaped by the SPARCS share needing post-acute care
    agep = 1.5 if age >= 80 else 1.0 if age >= 65 else 0.4
    shape = pr.pct_nursing_rehab / AVG_NURSING[case_id] if AVG_NURSING[case_id] > 0 else 1.0
    has_alc = (not transfer_out) and rng.random() < min(0.9, c.alc_prob * shape * SITE[site_id]["alc_f"] * agep)
    alc_dest = None
    alc_days = 0
    if has_alc:
        p_ltc = 0.80 if case_id == 17 else 0.35 if case_id in (8, 9) else 0.55
        p_rehab = 0.45 if case_id in (8, 9) else 0.15
        r = rng.random()
        alc_dest = "30" if r < p_ltc else "10" if r < p_ltc + p_rehab else "04"
        if alc_dest == "30":
            alc_days = rng.lognormal(math.log(18 * (1.5 if site_id == 4 else 1.0)), 0.9)
        elif alc_dest == "10":
            alc_days = rng.lognormal(math.log(6), 0.7)
        else:
            alc_days = rng.lognormal(math.log(5), 0.7)
        alc_days = max(1, int(round(alc_days)))

    # ---- death
    # ---- death: Ontario level from case_types.csv, shaped by SPARCS end-of-life share (died + hospice) by severity
    eol = pr.pct_died + pr.pct_hospice
    shape = eol / AVG_EOL[case_id] if AVG_EOL[case_id] > 0 else 1.0
    p_die = c.mortality_prob * shape * (1.25 if age >= 85 else 1.0) * (0.3 if has_alc else 1.0)
    died = (not transfer_out) and rng.random() < min(0.95, p_die)

    # ---- admission and ED times
    if urgent:
        admit_category = "U"
        if group == "Obstetric" or case_id in (18, 25):
            p_ed = c.ed_entry_pct                        # Ontario labour triage / palliative / paediatric flow
        else:
            p_ed = min(1.0, pr.pct_via_ed / c.urgent_pct)   # SPARCS share arriving through the ED
        ed_entry = rng.random() < p_ed
    else:
        admit_category = "L"
        ed_entry = False
    ed_decision = left_ed = None
    if ed_entry:
        entry_code = "E"
        hour = rng.choice(24, p=ED_HOUR_W)
        ed_decision = dt.datetime.combine(admit_date, dt.time(int(hour), int(rng.integers(60))))
        board_med = 8.5 * SITE[site_id]["board_f"] * (1 + 0.45 * max(0.0, winter(admit_date)))
        board_h = rng.lognormal(math.log(board_med), 0.85)
        admit_dt = ed_decision + TICK(minutes=int(rng.integers(5, 45)))
        left_ed = ed_decision + TICK(hours=float(board_h))
    elif group == "Obstetric":
        entry_code = "D"
        admit_dt = dt.datetime.combine(admit_date, dt.time(int(rng.integers(24)), int(rng.integers(60))))
        if not urgent:
            admit_dt = dt.datetime.combine(admit_date, dt.time(int(rng.integers(6, 9)), int(rng.integers(60))))
    elif not urgent:
        entry_code = "P" if (case_id == 27 and rng.random() < 0.15) else "D"
        admit_dt = dt.datetime.combine(admit_date, dt.time(int(rng.integers(6, 9)), int(rng.integers(60))))
    else:
        entry_code = "C" if rng.random() < 0.3 else "D"
        admit_dt = dt.datetime.combine(admit_date, dt.time(int(rng.integers(8, 20)), int(rng.integers(60))))

    if ed_entry and age >= 75:
        amb = "G" if rng.random() < 0.6 else "N"
    elif ed_entry:
        amb = "G" if rng.random() < 0.25 else "N"
    else:
        amb = "N"
    if amb == "G" and rng.random() < (0.04 if site_id == 4 else 0.005):
        amb = "A"

    # ---- discharge time
    acute_end = admit_dt + TICK(hours=acute_days * 24)
    if has_alc:
        disch = acute_end + TICK(days=alc_days)
    else:
        disch = acute_end
    if died:
        if has_alc:
            disch = acute_end + TICK(days=float(rng.uniform(1, max(2, alc_days))))
    else:
        hr = min(20.0, max(8.0, rng.normal(12.5, 1.8)))
        disch = dt.datetime.combine(disch.date(), dt.time(int(hr), int((hr % 1) * 60)))
        if group not in ("Obstetric",):
            if disch.weekday() == 5 and rng.random() < 0.35:
                disch += TICK(days=2)
            elif disch.weekday() == 6 and rng.random() < 0.45:
                disch += TICK(days=1)
    min_disch = (left_ed if left_ed else admit_dt) + TICK(hours=4)
    if disch < min_disch:
        disch = min_disch + TICK(hours=float(rng.uniform(0, 6)))
    if has_alc and disch.date() <= acute_end.date():
        disch = dt.datetime.combine(acute_end.date() + TICK(days=1), disch.time())

    total_los = max(1, (disch.date() - admit_dt.date()).days)
    if has_alc:
        alc_los = max(1, (disch.date() - acute_end.date()).days)
        alc_los = min(alc_los, total_los)
    else:
        alc_los = 0
    acute_los = total_los - alc_los

    # ---- disposition
    if died:
        disp = "72"
    elif transfer_out:
        disp = "10"
    elif has_alc:
        disp = alc_dest
    else:
        disp = live_disposition(pr, age)

    # ---- resource weight before ELOS-based adjustments (finished in finalize_elos_riw)
    riw = c.base_riw * (1 + 0.15 * level) * (1.6 if has_scu else 1.0) * math.exp(rng.normal(0, 0.12))

    # ---- special care unit rows
    scu_hours_total = 0.0
    if has_scu:
        scu_in = admit_dt + TICK(hours=float(rng.uniform(0, 12)))
        if not urgent and cci:
            scu_in = admit_dt + TICK(hours=float(rng.uniform(3, 8)))
        hrs = min(rng.lognormal(math.log(40), 0.8), max(4.0, (acute_end - scu_in).total_seconds() / 3600 * 0.8))
        unit = "Coronary Care Unit" if case_id in (10, 15, 20) else \
            "Surgical ICU" if group == "Surgical" else "Medical/Surgical ICU"
        scus.append(dict(tmp_id=sid, scu_seq_num=1, scu_unit_type=unit, scu_admit_datetime=scu_in,
                         scu_discharge_datetime=scu_in + TICK(hours=float(hrs))))
        scu_hours_total = round(hrs, 1)

    # ---- interventions
    seq = 0

    def add_iv(code, when, loc):
        nonlocal seq
        seq += 1
        interventions.append(dict(tmp_id=sid, interv_seq_num=seq, cci_code=code,
                                  intervention_date=when.date(), intervention_location=loc))

    if cci:
        if case_id == 8:
            cci = "1.VC.74" if rng.random() < 0.55 else "1.VA.53"
        if not urgent:
            when = admit_dt + TICK(hours=float(rng.uniform(1, 5)))
        else:
            when = admit_dt + TICK(hours=float(rng.uniform(2, min(60, acute_days * 24 * 0.6 + 3))))
        loc = "Delivery Room" if group == "Obstetric" else \
            "Endoscopy Suite" if cci.startswith("2.") else \
            "Cardiac Cath Lab" if cci == "1.IJ.50" else \
            "Inpatient Unit" if cci == "1.PZ.21" else "Operating Room"
        if when > disch:
            when = admit_dt
        add_iv(cci, when, loc)
    if has_scu and rng.random() < 0.40:
        add_iv("1.GZ.31", scus[-1]["scu_admit_datetime"], "ICU")
    p_tx = 0.45 if case_id == 14 else 0.30 if case_id == 8 else 0.03
    if rng.random() < p_tx:
        add_iv("1.LZ.19", admit_dt + TICK(hours=float(rng.uniform(1, 24))), "Inpatient Unit")

    # ---- diagnoses rows
    for i, (code, dtype) in enumerate(dx, start=1):
        diagnoses.append(dict(tmp_id=sid, diag_seq_num=i, diagnosis_code=code, diagnosis_type=dtype))

    # ---- service transfers (ALC is recorded as a service)
    transfers.append(dict(tmp_id=sid, transfer_seq_num=1, service_id=SERVICE_ID[service], transfer_datetime=admit_dt))
    if has_alc:
        alc_start = dt.datetime.combine(disch.date() - TICK(days=alc_los), acute_end.time())
        transfers.append(dict(tmp_id=sid, transfer_seq_num=2, service_id=99, transfer_datetime=alc_start))

    stay = dict(tmp_id=sid, patient_id=patient_id, institution_id=site_id, case_id=case_id,
                admit_datetime=admit_dt, admit_category=admit_category, entry_code=entry_code,
                admit_via_ambulance=amb, ed_decision_to_admit_datetime=ed_decision, left_ed_datetime=left_ed,
                discharge_datetime=disch, discharge_disposition=disp, mrp_service_id=SERVICE_ID[service],
                mrdx_code=mrdx, cmg_code=c.cmg_code, comorbidity_level=level, riw=riw,
                elos_days=np.nan, total_los_days=total_los, acute_los_days=acute_los, alc_los_days=alc_los,
                scu_hours=scu_hours_total, age_at_admission=age, is_planned_readmit_child=readmission)
    stays.append(stay)
    return stay


def build_newborn(mother_stay):
    """Newborn abstract for a hospital birth."""
    c_site = mother_stay["institution_id"]
    birth_dt = mother_stay["admit_datetime"] + TICK(hours=float(rng.uniform(2, 14)))
    if birth_dt >= mother_stay["discharge_datetime"]:
        birth_dt = mother_stay["admit_datetime"] + TICK(hours=2)
    _tmp_id[0] += 1
    sid = _tmp_id[0]
    sex = "F" if rng.random() < 0.49 else "M"
    pid = new_patient(c_site, 0, sex, birth_dt.date())
    nicu = rng.random() < 0.07
    dx = [("Z38.0", "M")]
    if nicu:
        dx.append((str(rng.choice(["P07.3", "P22.1", "P59.9"])), "1"))
        disch = birth_dt + TICK(days=float(rng.lognormal(math.log(7), 0.6)))
        disch = dt.datetime.combine(disch.date(), dt.time(int(rng.integers(10, 15)), int(rng.integers(60))))
        hrs = min((disch - birth_dt).total_seconds() / 3600 * 0.9, rng.lognormal(math.log(96), 0.7))
        scus.append(dict(tmp_id=sid, scu_seq_num=1, scu_unit_type="Neonatal ICU", scu_admit_datetime=birth_dt,
                         scu_discharge_datetime=birth_dt + TICK(hours=float(hrs))))
        scu_h = round(hrs, 1)
        disp = "10" if rng.random() < 0.10 else "05"
        riw, elos = 1.5 * math.exp(rng.normal(0, 0.15)), 8.0
    else:
        dx.append(("P59.9", "3")) if rng.random() < 0.08 else None
        disch = mother_stay["discharge_datetime"] + TICK(minutes=int(rng.integers(0, 30)))
        scu_h, disp = 0.0, "05"
        riw, elos = 0.2 * math.exp(rng.normal(0, 0.1)), 1.9
    for i, (code, dtype) in enumerate(dx, start=1):
        diagnoses.append(dict(tmp_id=sid, diag_seq_num=i, diagnosis_code=code, diagnosis_type=dtype))
    transfers.append(dict(tmp_id=sid, transfer_seq_num=1, service_id=SERVICE_ID["Newborn"], transfer_datetime=birth_dt))
    total_los = max(1, (disch.date() - birth_dt.date()).days)
    stays.append(dict(tmp_id=sid, patient_id=pid, institution_id=c_site, case_id=NEWBORN_CASE,
                      admit_datetime=birth_dt, admit_category="N", entry_code="N", admit_via_ambulance="N",
                      ed_decision_to_admit_datetime=None, left_ed_datetime=None, discharge_datetime=disch,
                      discharge_disposition=disp, mrp_service_id=SERVICE_ID["Newborn"], mrdx_code="Z38.0",
                      cmg_code="S28", comorbidity_level=1 if nicu else 0, riw=round(riw, 4), elos_days=elos,
                      total_los_days=total_los, acute_los_days=total_los, alc_los_days=0, scu_hours=scu_h,
                      age_at_admission=0, is_planned_readmit_child=False))


# ------------------------------------------------------------------ readmission rules
RELATED = {
    "cardiac": [4, 15, 20, 19, 26], "resp": [3, 5, 26], "other": [26, 12, 19, 11, 26],
}
CARDIAC, RESP = {4, 10, 15, 20}, {3, 5, 25}
CHRONIC = {3, 4, 5, 9, 10, 14, 15, 16, 17, 24}


def readmit_children(stay):
    c = CASES[stay["case_id"]]
    if stay["discharge_disposition"] in ("72", "73", "74") or c.case_group in ("Obstetric",):
        return []
    kids = []
    pid = stay["patient_id"]
    p = c.readmit_prob
    pat = patients[pid - 1]
    age = stay["age_at_admission"]
    if stay["discharge_disposition"] == "05" and age >= 75:
        p *= 1.4                                           # planted pattern: older patients sent home without support
    if pat["income_quintile"] == 1:
        p *= 1.3                                           # planted pattern: lowest-income neighbourhoods
    if stay["discharge_disposition"] in ("10", "30") or stay["alc_los_days"] > 0:
        p *= 0.5
    if rng.random() < min(0.5, p):
        gap = 1 + min(29, int(rng.exponential(9)))
        d = stay["discharge_datetime"].date() + TICK(days=gap)
        site = stay["institution_id"] if rng.random() < 0.88 else int(rng.choice([s for s in SITE if s != stay["institution_id"]]))
        if rng.random() < 0.55:
            case = stay["case_id"]
        else:
            fam = "cardiac" if stay["case_id"] in CARDIAC else "resp" if stay["case_id"] in RESP else "other"
            case = int(rng.choice(RELATED[fam]))
        if CASES[case].case_group == "Surgical" and case != 24:
            case = 26
        kids.append((case, site, d, True, pid, True))
    if stay["case_id"] in CHRONIC and rng.random() < 0.12:
        d = stay["discharge_datetime"].date() + TICK(days=int(rng.integers(31, 330)))
        case = stay["case_id"] if rng.random() < 0.5 else 26
        kids.append((case, stay["institution_id"], d, True, pid, False))
    return kids


# ------------------------------------------------------------------ expected LOS and RIW (CMG+ style)
def finalize_elos_riw(df):
    """ELOS = trimmed mean acute LOS of typical stays with the same case type, comorbidity level and age group,
    like CIHI derives it from a reference year. Scaled by 0.93 so the network runs a little above expected
    (assumption). Then finish the resource weight: atypical stays (died / transferred early) and long-stay outliers."""
    d = df.copy()
    d["age_grp"] = pd.cut(d.age_at_admission, [-1, 17, 64, 79, 200], labels=["0-17", "18-64", "65-79", "80+"])
    typical = d[~d.discharge_disposition.isin(["72", "73", "74", "10", "62", "61"])]

    def tmean(s):
        s = s.sort_values()
        k = int(len(s) * 0.025)
        return s.iloc[: len(s) - k].mean() if len(s) > 20 else np.nan

    cell = typical.groupby(["case_id", "comorbidity_level", "age_grp"], observed=True).acute_los_days.agg(["count", tmean])
    lvl = typical.groupby(["case_id", "comorbidity_level"]).acute_los_days.agg(["count", tmean])
    case = typical.groupby("case_id").acute_los_days.agg(tmean)
    elos = []
    for r in d.itertuples():
        v = np.nan
        key = (r.case_id, r.comorbidity_level, r.age_grp)
        if key in cell.index and cell.loc[key, "count"] >= 30:
            v = cell.loc[key, "tmean"]
        if pd.isna(v) and (r.case_id, r.comorbidity_level) in lvl.index and lvl.loc[(r.case_id, r.comorbidity_level), "count"] >= 30:
            v = lvl.loc[(r.case_id, r.comorbidity_level), "tmean"]
        if pd.isna(v):
            v = case.loc[r.case_id]
        elos.append(round(max(1.0, 0.93 * v), 1))
    df["elos_days"] = elos
    atyp = df.discharge_disposition.isin(["72", "73", "74", "10"]) & (df.acute_los_days < df.elos_days / 2)
    df.loc[atyp, "riw"] *= 0.7
    long = df.acute_los_days > 3 * df.elos_days
    df.loc[long, "riw"] += 0.06 * (df.loc[long, "acute_los_days"] - 3 * df.loc[long, "elos_days"])
    df["riw"] = df.riw.round(4)
    return df


# ------------------------------------------------------------------ main generation
def main():
    n_days = len(DAYS)
    n_index = int(ANNUAL_STAYS * n_days / 365.25 * 0.90)
    case_ids = [cid for cid in CASES]
    shares = np.array([CASES[c].share_pct for c in case_ids], dtype=float)

    site_ids = list(SITE)
    site_p = norm([SITE[s]["share"] for s in site_ids])
    site_case_p = {}
    for s in site_ids:
        f = np.array([SITE_CASE_FACTOR[s].get(c, 1.0) for c in case_ids])
        site_case_p[s] = norm(shares * f)

    queue = []
    for _ in range(n_index):
        s = int(rng.choice(site_ids, p=site_p))
        cid = int(rng.choice(case_ids, p=site_case_p[s]))
        c = CASES[cid]
        urgent = rng.random() < c.urgent_pct
        if c.case_group == "Obstetric" and urgent:
            p = P_BIRTH
        elif not urgent:
            p = P_ELECT
        else:
            p = P_URG_RESP if c.resp_season == "Y" else P_URG
        d = DAYS[int(rng.choice(n_days, p=p))]
        queue.append((cid, s, d, urgent, None, False))

    queue.sort(key=lambda q: q[2])
    dead = set()                                          # patients who died: no later admissions
    i = 0
    while i < len(queue):
        cid, s, d, urgent, pid, is_re = queue[i]
        i += 1
        if d > FY_END or pid in dead:
            continue
        st = build_stay(cid, s, d, urgent, pid, is_re)
        if st["discharge_disposition"] in ("72", "73", "74"):
            dead.add(st["patient_id"])
        if CASES[cid].case_group == "Obstetric":
            build_newborn(st)
        for kid in readmit_children(st):
            if kid[2] <= FY_END:
                queue.append(kid)
        if i % 5000 == 0:
            queue[i:] = sorted(queue[i:], key=lambda q: q[2])

    # ---------------------------------------------- keep DAD reporting window (by discharge date)
    df = pd.DataFrame(stays)
    df = df[(df.discharge_datetime.dt.date >= FY_START) & (df.discharge_datetime.dt.date <= FY_END)].copy()
    df = df.sort_values(["discharge_datetime", "tmp_id"]).reset_index(drop=True)
    df = finalize_elos_riw(df)
    df["abstract_id"] = np.arange(100001, 100001 + len(df))
    id_map = dict(zip(df.tmp_id, df.abstract_id))

    def remap(rows):
        t = pd.DataFrame(rows)
        t = t[t.tmp_id.isin(id_map)].copy()
        t.insert(0, "abstract_id", t.tmp_id.map(id_map))
        t = t.drop(columns="tmp_id")
        return t.sort_values(list(t.columns[:2])).reset_index(drop=True)

    f_dx, f_iv, f_scu, f_tr = remap(diagnoses), remap(interventions), remap(scus), remap(transfers)

    # ---------------------------------------------- dimensions
    dim_patient = pd.DataFrame(patients)
    dim_patient = dim_patient[dim_patient.patient_id.isin(df.patient_id)].drop(columns="home_site_id")

    # beds: set so average occupancy is about 95% (assumption, typical of Ontario acute care)
    census = {}
    for s in site_ids:
        sub = df[df.institution_id == s]
        nights = 0
        for a, b in zip(sub.admit_datetime, sub.discharge_datetime):
            a_d, b_d = max(a.date(), FY_START), min(b.date(), FY_END)
            nights += max(0, (b_d - a_d).days)
        census[s] = nights / ((FY_END - FY_START).days + 1)
    dim_inst = pd.DataFrame([dict(institution_id=s, institution_code=SITE[s]["code"], institution_name=SITE[s]["name"],
                                  network_name="Regional Health Network (fictional)", setting=SITE[s]["setting"],
                                  oh_region="Central", peer_group=SITE[s]["peer_group"],
                                  staffed_beds=int(math.ceil(census[s] / 0.95)))
                             for s in site_ids])

    dates = pd.date_range(GEN_START, FY_END, freq="D")
    dim_date = pd.DataFrame({"date_key": dates.strftime("%Y%m%d").astype(int), "date": dates.date})
    dim_date["calendar_year"] = dates.year
    dim_date["month_num"] = dates.month
    dim_date["month_name"] = dates.strftime("%b")
    dim_date["fiscal_year"] = [fiscal_year(d) for d in dim_date.date]
    dim_date["fiscal_period"] = [(d.month - 4) % 12 + 1 for d in dim_date.date]
    dim_date["fiscal_quarter"] = ["Q" + str(((d.month - 4) % 12) // 3 + 1) for d in dim_date.date]
    dim_date["weekday_name"] = dates.strftime("%A")
    dim_date["is_weekend"] = (dates.weekday >= 5).astype(int)
    dim_date["is_stat_holiday"] = [int(d in HOLIDAYS) for d in dim_date.date]

    cmg_rows = []
    elos_case = df.groupby("case_id").elos_days.mean()
    for cid, c in CASES.items():
        cmg_rows.append(dict(cmg_code=c.cmg_code, cmg_description=c.case_name, case_group=c.case_group,
                             typical_elos_days=round(elos_case.get(cid, np.nan), 1), typical_riw=c.base_riw,
                             hig_readmission_selected=c.hig_selected))
    cmg_rows.append(dict(cmg_code="S28", cmg_description="Newborn", case_group="Newborn",
                         typical_elos_days=round(elos_case.get(NEWBORN_CASE, 1.9), 1), typical_riw=0.2,
                         hig_readmission_selected="N"))
    dim_cmg = pd.DataFrame(cmg_rows)

    def chapter(code):
        ch = code[0]
        if ch in "AB": return "Infectious and parasitic diseases"
        if ch == "C" or (ch == "D" and int(code[1:3]) < 50): return "Neoplasms"
        if ch == "D": return "Blood and immune disorders"
        return {"E": "Endocrine, nutritional and metabolic", "F": "Mental and behavioural disorders",
                "G": "Nervous system", "I": "Circulatory system", "J": "Respiratory system",
                "K": "Digestive system", "L": "Skin and subcutaneous tissue", "M": "Musculoskeletal system",
                "N": "Genitourinary system", "O": "Pregnancy and childbirth", "P": "Perinatal conditions",
                "R": "Symptoms and abnormal findings", "S": "Injury", "T": "Injury and poisoning",
                "Z": "Factors influencing health status"}.get(ch, "Other")

    dim_dx = pd.DataFrame([dict(diagnosis_code=k, diagnosis_description=v, icd_chapter=chapter(k))
                           for k, v in sorted(DX_DESC.items())])
    dim_cci = pd.DataFrame([dict(cci_code=k, intervention_description=v) for k, v in sorted(CCI_DESC.items())])
    dim_service = pd.DataFrame(SERVICES, columns=["service_id", "service_name", "service_group"])
    dim_disp = pd.DataFrame(DISPOSITIONS, columns=["disposition_code", "disposition_description", "disposition_group"])

    fact = df[["abstract_id", "patient_id", "institution_id", "admit_datetime", "admit_category", "entry_code",
               "admit_via_ambulance", "ed_decision_to_admit_datetime", "left_ed_datetime", "discharge_datetime",
               "discharge_disposition", "mrp_service_id", "mrdx_code", "cmg_code", "comorbidity_level", "riw",
               "elos_days", "total_los_days", "acute_los_days", "alc_los_days", "scu_hours",
               "age_at_admission"]].copy()

    # ---------------------------------------------- planned data quality errors (about 2%)
    log = []
    ids = list(fact.abstract_id)

    def sample(n, mask=None):
        pool = fact.loc[mask, "abstract_id"].tolist() if mask is not None else ids
        used = {r["abstract_id"] for r in log}
        pool = [x for x in pool if x not in used]
        return list(rng.choice(pool, size=min(n, len(pool)), replace=False))

    n = len(fact)
    ed_mask = fact.entry_code == "E"
    for a in sample(int(ed_mask.sum() * 0.008), ed_mask):
        fact.loc[fact.abstract_id == a, "left_ed_datetime"] = pd.NaT
        log.append(dict(abstract_id=a, error_code="E01", error="Missing date/time patient left ED"))
    for a in sample(int(n * 0.002), ed_mask):
        r = fact.abstract_id == a
        dec, left = fact.loc[r, "ed_decision_to_admit_datetime"].iloc[0], fact.loc[r, "left_ed_datetime"].iloc[0]
        if pd.notna(left):
            fact.loc[r, ["ed_decision_to_admit_datetime", "left_ed_datetime"]] = [left, dec]
            log.append(dict(abstract_id=a, error_code="E02", error="ED decision to admit after patient left ED"))
    for a in sample(int(n * 0.0015), fact.alc_los_days > 0):
        r = fact.abstract_id == a
        fact.loc[r, "alc_los_days"] = fact.loc[r, "total_los_days"] + int(rng.integers(1, 10))
        log.append(dict(abstract_id=a, error_code="E03", error="ALC days greater than total length of stay"))
    for a in sample(int(n * 0.001)):
        r = fact.abstract_id == a
        adm, dis = fact.loc[r, "admit_datetime"].iloc[0], fact.loc[r, "discharge_datetime"].iloc[0]
        fact.loc[r, ["admit_datetime", "discharge_datetime"]] = [dis, adm]
        log.append(dict(abstract_id=a, error_code="E04", error="Discharge date/time before admission date/time"))
    for a in sample(int(n * 0.0015)):
        fact.loc[fact.abstract_id == a, "discharge_disposition"] = "99"
        log.append(dict(abstract_id=a, error_code="E06", error="Invalid discharge disposition code"))
    for a in sample(int(n * 0.001)):
        fact.loc[fact.abstract_id == a, "mrdx_code"] = "XXX"
        f_dx.loc[(f_dx.abstract_id == a) & (f_dx.diagnosis_type == "M"), "diagnosis_code"] = "XXX"
        log.append(dict(abstract_id=a, error_code="E07", error="Invalid most responsible diagnosis code"))
    for a in sample(int(n * 0.001), fact.admit_category != "N"):
        r = fact.abstract_id == a
        fact.loc[r, "age_at_admission"] = fact.loc[r, "age_at_admission"] + 40
        log.append(dict(abstract_id=a, error_code="E08", error="Age at admission does not match birth date"))
    for a in sample(int(n * 0.001)):
        fact.loc[fact.abstract_id == a, "mrp_service_id"] = np.nan
        log.append(dict(abstract_id=a, error_code="E09", error="Missing most responsible provider service"))
    for a in sample(int(n * 0.001)):
        fact.loc[fact.abstract_id == a, "elos_days"] = np.nan
        log.append(dict(abstract_id=a, error_code="E10", error="Missing expected length of stay (grouping failed)"))
    # duplicates last: copy rows with a new abstract id
    dup_src = sample(int(n * 0.003))
    next_id = int(fact.abstract_id.max()) + 1
    dup_rows, dup_dx = [], []
    for a in dup_src:
        row = fact[fact.abstract_id == a].copy()
        row["abstract_id"] = next_id
        dup_rows.append(row)
        d = f_dx[f_dx.abstract_id == a].copy()
        d["abstract_id"] = next_id
        dup_dx.append(d)
        log.append(dict(abstract_id=next_id, error_code="E05", error=f"Duplicate of abstract {a}"))
        next_id += 1
    fact = pd.concat([fact] + dup_rows, ignore_index=True)
    f_dx = pd.concat([f_dx] + dup_dx, ignore_index=True)
    fact["mrp_service_id"] = fact["mrp_service_id"].astype("Int64")

    # ---------------------------------------------- write
    out = {
        "fact_discharge": fact, "fact_diagnosis": f_dx, "fact_intervention": f_iv, "fact_scu": f_scu,
        "fact_service_transfer": f_tr, "dim_patient": dim_patient, "dim_institution": dim_inst,
        "dim_date": dim_date, "dim_cmg": dim_cmg, "dim_diagnosis": dim_dx, "dim_intervention_code": dim_cci,
        "dim_service": dim_service, "dim_disposition": dim_disp,
    }
    for name, t in out.items():
        t.to_csv(os.path.join(DATA_DIR, f"{name}.csv"), index=False, date_format="%Y-%m-%d %H:%M:%S")
        print(f"{name:24s} {len(t):>8,} rows")
    pd.DataFrame(log).sort_values("abstract_id").to_csv(os.path.join(VAL_DIR, "dq_injected_errors.csv"), index=False)
    print(f"planned data quality errors: {len(log)} ({len(log) / len(fact):.1%} of abstracts)")


if __name__ == "__main__":
    main()
