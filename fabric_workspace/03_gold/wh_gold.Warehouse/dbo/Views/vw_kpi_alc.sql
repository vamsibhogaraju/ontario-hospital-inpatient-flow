-- Question 2: how many bed days go to ALC? ALC rate (share of discharges with ALC days) and Percent ALC days.
-- For site leads, bed flow and the home and community care partners.
CREATE   VIEW dbo.vw_kpi_alc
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