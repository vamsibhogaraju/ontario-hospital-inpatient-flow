# Ontario Hospital Inpatient Flow Analytics

An end-to-end analytics project that answers three questions hospital leaders ask every week: who stays longer than expected, how many beds go to Alternate Level of Care (ALC), and who comes back within 30 days.

Microsoft Fabric | PySpark | T-SQL | Power BI | DAX | Row-level security

![Overview page of the Hospital Inpatient Flow Dashboard](docs/screenshots/05_report_overview.png)

Leadership memo: [2-page PDF](docs/leadership_memo.pdf)

---

## The business problem

*Regional Health Network* is a fictional network of 4 hospital sites in the Ontario Health Central region:

| Site | Short form | Setting |
|---|---|---|
| Teaching Hospital | TCH | Urban |
| Community Hospital North | CHN | Suburban |
| Community Hospital East | CHE | Suburban |
| Rural Hospital | RUR | Rural |

Leadership asked three questions:

1. **Stays longer than expected:** which patients stay longer than their expected length of stay (ELOS)?
2. **ALC bed days:** how many bed days go to patients who no longer need acute care but are waiting for a place to go?
3. **30-day readmissions:** who comes back to the same hospital within 30 days?

## Key findings

| Question | Finding | So what |
|---|---|---|
| Stays longer than expected | Community Hospital East (CHE) keeps chronic obstructive pulmonary disease (COPD), heart failure and pneumonia patients longer than expected: length of stay (LOS) to ELOS ratio of 1.113, 1.076 and 1.171 (1.000 = as expected). That is about 15% above the other sites, with nearly twice their share of very long stays (7.1% vs 4.0%). | At site level CHE looks normal (1.014). The problem only shows up by condition, so a review should target these three patient groups at CHE. |
| ALC bed days | Rural Hospital (RUR) loses 29.5% of its bed days to ALC, against a network value of 15.9% (12.9% to 16.1% at the other sites). | RUR's acute care is on target (LOS to ELOS ratio 0.993). The fix is in discharge options such as long-term care and home care, not in treatment. |
| 30-day readmissions | Patients aged 75+ sent home without support are readmitted within 30 days 16.6% of the time (303 of 1,824), against 11.3% with support (81 of 717). | Home support at discharge is a readmission lever for older patients. Under 75 the pattern reverses (10.5% vs 12.3%), so the target group is clear. |

## Dashboard

The Power BI report has 4 pages with synced filters for fiscal year, fiscal quarter and hospital site. The headline KPI tiles show the network value underneath for comparison.

**Length of stay:** LOS compared with expected by site and by condition, plus the share of very long stays.

![Length of stay page](docs/screenshots/06_report_length_of_stay.png)

**ALC bed days:** share of bed days that were ALC by site, by fiscal quarter and by age group.

![ALC bed days page](docs/screenshots/07_report_alc.png)

**Readmissions:** 30-day readmission rate by age and support at home, by site and by condition.

![Readmissions page](docs/screenshots/08_report_readmissions.png)

**Row-level security (RLS):** each site manager sees only their own site, while the network benchmark stays visible to everyone. Tested with "View as" a Rural Hospital manager: only RUR shows (29.5% ALC days), and the network value still shows 15.9%.

## KPI definitions

Every ratio is the sum of the numerator divided by the sum of the denominator, never an average of ratios. Newborns are left out of the LOS and ALC measures.

| KPI | Definition | Network value |
|---|---|---:|
| LOS vs expected (LOS to ELOS ratio) | Sum of acute LOS days divided by sum of ELOS days, for typical cases (not died, transferred, left against advice or long-stay outlier). Above 1 = longer than expected. | 1.003 |
| Average length of stay (ALOS) | Sum of total LOS days (acute + ALC) divided by the number of stays. | 6.53 days |
| Percent ALC days | Sum of ALC days divided by sum of total LOS days. | 15.9% |
| ALC rate | Share of discharges with at least 1 ALC day. | 5.9% |
| 30-day readmission rate | Urgent readmission to the same site within 30 days of discharge, for Ontario's Health Based Allocation Model (HBAM) Inpatient Grouper (HIG) selected conditions. Excludes deaths and transfers out. | 12.0% |
| Network benchmark | The same KPI calculated for all 4 sites together, by fiscal quarter. Not filtered by RLS, so every user can compare their site with the network. | |

## Architecture

```mermaid
flowchart LR
    GEN["Synthetic data generator<br/>(Python)"] --> BR

    subgraph PL["pl_dad_refresh pipeline: runs bronze, silver, gold in order"]
        BR["lh_bronze<br/>raw DAD tables"] --> SI["lh_silver<br/>106 data quality rules"]
        SI --> GO["lh_gold<br/>star schema"]
    end

    GO --> WH["wh_gold<br/>T-SQL KPI views<br/>(the SQL baseline)"]
    GO --> SM["Power BI semantic model<br/>(Import mode, RLS)"]
    WH -. "DAX validated against" .-> SM
    SM --> RP["Power BI report<br/>(4 pages)"]
```

- **Bronze:** loads the raw CSV files into Delta tables as they are. Rerun-safe (overwrite), and a broken file writes nothing.
- **Silver:** cleans, types and checks the data with 106 rules. Removes duplicates, then flags errors and logs every issue in a `dq_issues` table.
- **Gold:** a star schema (`fact_stay` plus 8 dimension tables) with the KPI flags already built in.
- **Warehouse:** 6 T-SQL views return numerators, denominators and ratios. They are the official baseline the DAX measures must match.
- **Semantic model:** Import mode, 34 DAX measures, one RLS role.

The Fabric task flow:

![Fabric task flow](docs/screenshots/01_task_flow.png)

![Fabric workspace with task flow and folders](docs/screenshots/03_workspace_task_flow.png)

A full pipeline run, with all 3 notebooks succeeding:

![pl_dad_refresh pipeline run](docs/screenshots/02_pipeline_run.png)

## Data

**No real patient data is used anywhere in this project.** All patients, sites and records are synthetic.

The data follows the format of the Canadian Institute for Health Information (CIHI) Discharge Abstract Database (DAD) and covers 2 fiscal years, FY2024-25 and FY2025-26 (April 1, 2024 to March 31, 2026).

| Item | Count |
|---|---:|
| Source tables | 13 (5 fact, 8 dimension) |
| Inpatient stays generated | 60,570 |
| Patients | 55,725 |
| Discharges per fiscal year, newborns excluded | 26,914 |
| Stays in gold after cleaning | 59,484 |

**How realism was built:**
- **CIHI DAD format:** the same fields and codes as a real abstract, such as admit category, entry code, discharge disposition, most responsible diagnosis, ALC days and special care unit hours.
- **Real patterns from New York SPARCS 2023:** severity mix, LOS spread by severity, age and sex mix, emergency department arrival and discharge destinations, taken from the public de-identified inpatient discharge data.
- **CIHI and Ontario benchmarks:** case mix shares and average LOS by condition are set from CIHI figures, and ALC and readmission levels are checked against Canadian and Ontario ranges. Every parameter and its source is listed in `generator/case_types.csv`.

**Realism check: 38 of 38 checks pass.** Examples: hospital days that were ALC 15.9% (Canada 17.0%), heart failure average acute LOS 10.2 days (CIHI 9.6), Caesarean birth 2.7 days (CIHI 2.7).

Diagnosis and intervention codes are illustrative. Case mix groups are simplified stand-ins (S01 to S28), because the real CIHI grouper is licensed.

## Data quality

The generator plants errors in the data so the cleaning step has real work to do. The answer key was not opened until cleaning was finished.

| Check | Result |
|---|---|
| Planted errors (10 types) | 1,086 (1.8% of stays) |
| Caught by the silver rules | 1,086 of 1,086 (count check per error type) |
| Duplicate stays removed | 181, plus 567 of their diagnosis rows |
| Stays flagged with an error and left out of the KPIs | 905 |
| Profiling checks run before cleaning | 125 |
| DAX measures vs SQL baseline, network and each of the 4 sites | All match |

The 106 silver rules are 3 removal rules (duplicates), 97 error rules and 6 warning rules. Warnings are small timing slips; those stays still count in the KPIs.

The score compares counts per error type, not abstract by abstract. It strongly suggests every planted error was caught with no false alarms, but does not prove it.

## Tech stack

| Area | Tools |
|---|---|
| Data generation | Python, pandas, NumPy |
| Storage | Microsoft Fabric lakehouses (Delta tables) |
| Transformation | PySpark notebooks |
| Warehouse | Fabric Warehouse, T-SQL views |
| Orchestration | Fabric Data Pipeline |
| Semantic model | Power BI, Import mode, DAX |
| Security | Row-level security (RLS) |
| Version control | Git, Fabric Git integration, GitHub |

## Repository structure

```
fabric_workspace/        Fabric items, synced with Fabric Git integration
  01_bronze/             lh_bronze lakehouse, bronze load and check notebooks
  02_silver/             lh_silver lakehouse, profiling, cleaning and export notebooks
  03_gold/               lh_gold lakehouse, gold build notebook, wh_gold warehouse and KPI views
  04_reporting/          Power BI semantic model and report
  05_orchestration/      pl_dad_refresh pipeline
generator/               Synthetic data generator (Python) and 2 parameter tables
docs/screenshots/        Dashboard and Fabric screenshots
```

## How to reproduce

1. Install Python with pandas and NumPy: `pip install pandas numpy`.
2. From the repository root, run `python generator/generate_dad.py`. It writes the 13 CSV files to `data/` and the answer key to `validation/`.
3. In Microsoft Fabric, create a workspace, connect it to this repository with Git integration (folder `fabric_workspace`) and sync.
4. Upload the 13 CSV files to `lh_bronze` under `Files/landing/dad/2026-12-06/` (the batch folder the pipeline reads).
5. Run the `pl_dad_refresh` pipeline. It runs the bronze, silver and gold notebooks in order.
6. Point the semantic model at your `lh_gold` SQL analytics endpoint, refresh it, and replace the emails in the `site_access` table with your own users for RLS.

## About me

**Vamsi Bhogaraju**, Data Analyst

- LinkedIn: https://www.linkedin.com/in/vamsibhogaraju/
- Portfolio: https://vamsibhogarajuportfolionew.vercel.app/
