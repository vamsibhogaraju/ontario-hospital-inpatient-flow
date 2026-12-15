-- Fabric notebook source

-- METADATA ********************

-- META {
-- META   "kernel_info": {
-- META     "name": "sqldatawarehouse"
-- META   },
-- META   "dependencies": {
-- META     "warehouse": {
-- META       "default_warehouse": "527b9c95-9eaf-90ec-4825-7afacf53ecba",
-- META       "known_warehouses": [
-- META         {
-- META           "id": "527b9c95-9eaf-90ec-4825-7afacf53ecba",
-- META           "type": "Datawarehouse"
-- META         }
-- META       ]
-- META     }
-- META   }
-- META }

-- CELL ********************

-- Question 1: which stays run longer than expected? Typical-case LOS / expected length of stay (ELOS) ratio (the headline),
-- plus the long-stay outlier rate and the ratio over all stays (D11). For site leads and the patient flow team.
CREATE OR ALTER VIEW dbo.vw_kpi_los_elos
AS
SELECT
    f.institution_code,
    f.fiscal_year,
    f.fiscal_quarter,
    f.cmg_code,
    f.age_group,
    -- headline: typical cases only
    SUM(CASE WHEN f.is_typical_case = 1 THEN 1 ELSE 0 END) AS typical_stays,
    SUM(CASE WHEN f.is_typical_case = 1 THEN f.acute_los_days ELSE 0 END) AS typical_sum_acute_los_days,
    SUM(CASE WHEN f.is_typical_case = 1 THEN f.elos_days ELSE 0 END) AS typical_sum_elos_days,
    CAST(CAST(SUM(CASE WHEN f.is_typical_case = 1 THEN f.acute_los_days ELSE 0 END) AS DECIMAL(18, 4))
         / NULLIF(CAST(SUM(CASE WHEN f.is_typical_case = 1 THEN f.elos_days ELSE 0 END) AS DECIMAL(18, 4)), 0)
         AS DECIMAL(9, 4)) AS los_elos_ratio,
    SUM(CASE WHEN f.is_typical_case = 1 THEN f.los_minus_elos_days ELSE 0 END) AS typical_sum_los_minus_elos_days,
    SUM(CASE WHEN f.is_typical_case = 1 AND f.los_minus_elos_days > 0 THEN 1 ELSE 0 END) AS typical_stays_over_elos,
    -- also shown (D11): all stays, long-stay outliers
    COUNT(*) AS all_stays,
    SUM(CASE WHEN f.is_long_stay_outlier = 1 THEN 1 ELSE 0 END) AS long_stay_outliers,
    CAST(CAST(SUM(CASE WHEN f.is_long_stay_outlier = 1 THEN 1 ELSE 0 END) AS DECIMAL(18, 4))
         / NULLIF(COUNT(*), 0) AS DECIMAL(9, 4)) AS long_stay_outlier_rate,
    SUM(f.acute_los_days) AS all_sum_acute_los_days,
    SUM(f.elos_days) AS all_sum_elos_days,
    CAST(CAST(SUM(f.acute_los_days) AS DECIMAL(18, 4))
         / NULLIF(CAST(SUM(f.elos_days) AS DECIMAL(18, 4)), 0) AS DECIMAL(9, 4)) AS los_elos_ratio_all_stays
FROM lh_gold.dbo.fact_stay AS f
WHERE f.is_newborn = 0
GROUP BY f.institution_code, f.fiscal_year, f.fiscal_quarter, f.cmg_code, f.age_group;
GO


-- METADATA ********************

-- META {
-- META   "language": "python",
-- META   "language_group": "synapse_pyspark"
-- META }

-- CELL ********************

-- Question 2: how many bed days go to ALC? ALC rate (share of discharges with ALC days) and Percent ALC days.
-- For site leads, bed flow and the home and community care partners.
CREATE OR ALTER VIEW dbo.vw_kpi_alc
AS
SELECT
    f.institution_code,
    f.fiscal_year,
    f.fiscal_quarter,
    f.cmg_code,
    f.age_group,
    COUNT(*) AS discharges,
    SUM(CASE WHEN f.has_alc = 1 THEN 1 ELSE 0 END) AS discharges_with_alc,
    CAST(CAST(SUM(CASE WHEN f.has_alc = 1 THEN 1 ELSE 0 END) AS DECIMAL(18, 4))
         / NULLIF(COUNT(*), 0) AS DECIMAL(9, 4)) AS alc_rate,
    SUM(f.total_los_days) AS sum_total_los_days,
    SUM(f.alc_los_days) AS sum_alc_los_days,
    CAST(CAST(SUM(f.alc_los_days) AS DECIMAL(18, 4))
         / NULLIF(CAST(SUM(f.total_los_days) AS DECIMAL(18, 4)), 0) AS DECIMAL(9, 4)) AS pct_alc_days
FROM lh_gold.dbo.fact_stay AS f
WHERE f.is_newborn = 0
GROUP BY f.institution_code, f.fiscal_year, f.fiscal_quarter, f.cmg_code, f.age_group;
GO

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

-- Question 3: who comes back within 30 days? 30-day readmission rate for the Health Based Allocation Model (HBAM)
-- Inpatient Grouper (HIG) selected conditions, by the index stay's site, quarter, CMG and age group. For quality leads.
CREATE OR ALTER VIEW dbo.vw_kpi_readmission_30d
AS
SELECT
    f.institution_code,
    f.fiscal_year,
    f.fiscal_quarter,
    f.cmg_code,
    f.age_group,
    COUNT(*) AS index_stays,
    SUM(CASE WHEN f.has_readmission_30d = 1 THEN 1 ELSE 0 END) AS readmitted_30d,
    CAST(CAST(SUM(CASE WHEN f.has_readmission_30d = 1 THEN 1 ELSE 0 END) AS DECIMAL(18, 4))
         / NULLIF(COUNT(*), 0) AS DECIMAL(9, 4)) AS readmission_rate
FROM lh_gold.dbo.fact_stay AS f
WHERE f.is_readmit_index = 1
  AND f.readmit_followup_complete = 1
GROUP BY f.institution_code, f.fiscal_year, f.fiscal_quarter, f.cmg_code, f.age_group;
GO

-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

-- Question 3, detail: the same readmission rate, also by discharge disposition, home group, age 75+ band and
-- neighbourhood income quintile. For quality analysts looking for the groups at risk.
CREATE OR ALTER VIEW dbo.vw_kpi_readmission_30d_detail
AS
WITH idx AS (
    SELECT
        f.institution_code,
        f.fiscal_year,
        f.fiscal_quarter,
        f.cmg_code,
        f.age_group,
        CASE WHEN f.age_at_admission >= 75 THEN '75+' ELSE 'Under 75' END AS age_band_75,
        f.discharge_disposition,
        f.disposition_group,
        CASE f.discharge_disposition
            WHEN '04' THEN 'Home with support'
            WHEN '05' THEN 'Home without support'
            ELSE 'Other destination'
        END AS discharge_home_group,
        f.income_quintile,
        CASE WHEN f.has_readmission_30d = 1 THEN 1 ELSE 0 END AS readmitted
    FROM lh_gold.dbo.fact_stay AS f
    WHERE f.is_readmit_index = 1
      AND f.readmit_followup_complete = 1
)
SELECT
    institution_code,
    fiscal_year,
    fiscal_quarter,
    cmg_code,
    age_group,
    age_band_75,
    discharge_disposition,
    disposition_group,
    discharge_home_group,
    income_quintile,
    COUNT(*) AS index_stays,
    SUM(readmitted) AS readmitted_30d,
    CAST(CAST(SUM(readmitted) AS DECIMAL(18, 4)) / NULLIF(COUNT(*), 0) AS DECIMAL(9, 4)) AS readmission_rate
FROM idx
GROUP BY institution_code, fiscal_year, fiscal_quarter, cmg_code, age_group, age_band_75,
         discharge_disposition, disposition_group, discharge_home_group, income_quintile;
GO


-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

-- Question 3, planted pattern: readmission rate by age group and discharge home group (home with support (04) vs
-- home without support (05)). Shows whether patients 75+ sent home without support come back more. For discharge planners.
CREATE OR ALTER VIEW dbo.vw_kpi_readmission_age_home
AS
WITH idx AS (
    SELECT
        f.institution_code,
        f.fiscal_year,
        f.fiscal_quarter,
        f.age_group,
        CASE WHEN f.age_at_admission >= 75 THEN '75+' ELSE 'Under 75' END AS age_band_75,
        CASE f.discharge_disposition
            WHEN '04' THEN 'Home with support'
            WHEN '05' THEN 'Home without support'
            ELSE 'Other destination'
        END AS discharge_home_group,
        CASE WHEN f.has_readmission_30d = 1 THEN 1 ELSE 0 END AS readmitted
    FROM lh_gold.dbo.fact_stay AS f
    WHERE f.is_readmit_index = 1
      AND f.readmit_followup_complete = 1
)
SELECT
    institution_code,
    fiscal_year,
    fiscal_quarter,
    age_group,
    age_band_75,
    discharge_home_group,
    COUNT(*) AS index_stays,
    SUM(readmitted) AS readmitted_30d,
    CAST(CAST(SUM(readmitted) AS DECIMAL(18, 4)) / NULLIF(COUNT(*), 0) AS DECIMAL(9, 4)) AS readmission_rate
FROM idx
GROUP BY institution_code, fiscal_year, fiscal_quarter, age_group, age_band_75, discharge_home_group;
GO


-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************

-- All questions: one row per site and fiscal quarter with the numerators, denominators and ratios of every KPI above,
-- including the long-stay outlier rate and the ratio over all stays (D11). For the leadership quarterly summary page.
CREATE OR ALTER VIEW dbo.vw_kpi_summary
AS
WITH s AS (
    SELECT
        f.institution_code,
        f.fiscal_year,
        f.fiscal_quarter,
        CASE WHEN f.is_newborn = 0 THEN 1 ELSE 0 END AS los_alc_stay,
        CASE WHEN f.is_newborn = 0 AND f.is_typical_case = 1 THEN 1 ELSE 0 END AS typical_stay,
        CASE WHEN f.is_newborn = 0 AND f.is_typical_case = 1 THEN f.acute_los_days ELSE 0 END AS typical_acute_los_days,
        CASE WHEN f.is_newborn = 0 AND f.is_typical_case = 1 THEN f.elos_days ELSE 0 END AS typical_elos_days,
        CASE WHEN f.is_newborn = 0 AND f.is_long_stay_outlier = 1 THEN 1 ELSE 0 END AS long_stay_outlier,
        CASE WHEN f.is_newborn = 0 THEN f.acute_los_days ELSE 0 END AS all_acute_los_days,
        CASE WHEN f.is_newborn = 0 THEN f.elos_days ELSE 0 END AS all_elos_days,
        CASE WHEN f.is_newborn = 0 AND f.has_alc = 1 THEN 1 ELSE 0 END AS alc_stay,
        CASE WHEN f.is_newborn = 0 THEN f.total_los_days ELSE 0 END AS total_los_days,
        CASE WHEN f.is_newborn = 0 THEN f.alc_los_days ELSE 0 END AS alc_los_days,
        CASE WHEN f.is_readmit_index = 1 AND f.readmit_followup_complete = 1 THEN 1 ELSE 0 END AS index_stay,
        CASE WHEN f.is_readmit_index = 1 AND f.readmit_followup_complete = 1 AND f.has_readmission_30d = 1
             THEN 1 ELSE 0 END AS readmitted
    FROM lh_gold.dbo.fact_stay AS f
)
SELECT
    institution_code,
    fiscal_year,
    fiscal_quarter,
    -- question 1: headline (typical cases)
    SUM(typical_stay) AS typical_stays,
    SUM(typical_acute_los_days) AS typical_sum_acute_los_days,
    SUM(typical_elos_days) AS typical_sum_elos_days,
    CAST(CAST(SUM(typical_acute_los_days) AS DECIMAL(18, 4))
         / NULLIF(CAST(SUM(typical_elos_days) AS DECIMAL(18, 4)), 0) AS DECIMAL(9, 4)) AS los_elos_ratio,
    -- question 1: also shown (D11)
    SUM(los_alc_stay) AS all_stays,
    SUM(long_stay_outlier) AS long_stay_outliers,
    CAST(CAST(SUM(long_stay_outlier) AS DECIMAL(18, 4))
         / NULLIF(SUM(los_alc_stay), 0) AS DECIMAL(9, 4)) AS long_stay_outlier_rate,
    SUM(all_acute_los_days) AS all_sum_acute_los_days,
    SUM(all_elos_days) AS all_sum_elos_days,
    CAST(CAST(SUM(all_acute_los_days) AS DECIMAL(18, 4))
         / NULLIF(CAST(SUM(all_elos_days) AS DECIMAL(18, 4)), 0) AS DECIMAL(9, 4)) AS los_elos_ratio_all_stays,
    -- question 2: ALC
    SUM(los_alc_stay) AS discharges,
    SUM(alc_stay) AS discharges_with_alc,
    CAST(CAST(SUM(alc_stay) AS DECIMAL(18, 4)) / NULLIF(SUM(los_alc_stay), 0) AS DECIMAL(9, 4)) AS alc_rate,
    SUM(total_los_days) AS sum_total_los_days,
    SUM(alc_los_days) AS sum_alc_los_days,
    CAST(CAST(SUM(alc_los_days) AS DECIMAL(18, 4))
         / NULLIF(CAST(SUM(total_los_days) AS DECIMAL(18, 4)), 0) AS DECIMAL(9, 4)) AS pct_alc_days,
    -- question 3: readmission
    SUM(index_stay) AS index_stays,
    SUM(readmitted) AS readmitted_30d,
    CAST(CAST(SUM(readmitted) AS DECIMAL(18, 4)) / NULLIF(SUM(index_stay), 0) AS DECIMAL(9, 4)) AS readmission_rate
FROM s
GROUP BY institution_code, fiscal_year, fiscal_quarter;
GO


-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }

-- CELL ********************


-- METADATA ********************

-- META {
-- META   "language": "sql",
-- META   "language_group": "sqldatawarehouse"
-- META }
