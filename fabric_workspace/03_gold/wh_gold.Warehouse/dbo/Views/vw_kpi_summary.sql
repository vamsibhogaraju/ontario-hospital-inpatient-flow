-- All questions: one row per site and fiscal quarter with the numerators, denominators and ratios of every KPI above,
-- including the long-stay outlier rate and the ratio over all stays (D11). For the leadership quarterly summary page.
CREATE   VIEW dbo.vw_kpi_summary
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