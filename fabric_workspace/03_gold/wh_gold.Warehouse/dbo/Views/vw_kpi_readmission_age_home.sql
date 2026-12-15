-- Question 3, planted pattern: readmission rate by age group and discharge home group (home with support (04) vs
-- home without support (05)). Shows whether patients 75+ sent home without support come back more. For discharge planners.
CREATE   VIEW dbo.vw_kpi_readmission_age_home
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