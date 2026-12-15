-- Question 1: which stays run longer than expected? Typical-case LOS / expected length of stay (ELOS) ratio (the headline),
-- plus the long-stay outlier rate and the ratio over all stays (D11). For site leads and the patient flow team.
CREATE   VIEW dbo.vw_kpi_los_elos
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