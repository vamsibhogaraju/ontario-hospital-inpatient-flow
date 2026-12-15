-- Question 3, detail: the same readmission rate, also by discharge disposition, home group, age 75+ band and
-- neighbourhood income quintile. For quality analysts looking for the groups at risk.
CREATE   VIEW dbo.vw_kpi_readmission_30d_detail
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