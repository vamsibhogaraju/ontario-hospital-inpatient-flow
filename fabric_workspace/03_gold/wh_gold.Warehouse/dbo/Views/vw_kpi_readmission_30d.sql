-- Question 3: who comes back within 30 days? 30-day readmission rate for the Health Based Allocation Model (HBAM)
-- Inpatient Grouper (HIG) selected conditions, by the index stay's site, quarter, CMG and age group. For quality leads.
CREATE   VIEW dbo.vw_kpi_readmission_30d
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