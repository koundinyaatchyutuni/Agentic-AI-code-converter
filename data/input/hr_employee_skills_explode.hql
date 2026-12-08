-- HR analytics: explode nested skills/certifications, sample data and build a pivot.
CREATE TABLE IF NOT EXISTS hr.employee_profile (
    emp_id          INT,
    name            STRING,
    dept            STRING,
    hire_date       STRING,
    skills          MAP<STRING, INT>,
    certifications  ARRAY<STRUCT<name:STRING, issued:STRING, expires:STRING>>,
    manager_chain   ARRAY<INT>
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '|'
    COLLECTION ITEMS TERMINATED BY ','
    MAP KEYS TERMINATED BY ':'
STORED AS TEXTFILE;

-- Skill matrix: one row per employee per skill.
CREATE TEMPORARY TABLE tmp_skill_matrix AS
SELECT
    e.emp_id,
    e.dept,
    s.skill_name,
    s.skill_level,
    NTILE(4) OVER (PARTITION BY s.skill_name ORDER BY s.skill_level DESC) AS skill_quartile,
    floor(months_between(current_date, to_date(e.hire_date)) / 12)       AS tenure_years
FROM hr.employee_profile e
LATERAL VIEW explode(e.skills) s AS skill_name, skill_level;

-- Certifications expiring in the next 90 days.
SELECT
    e.emp_id,
    e.name,
    cert.name                                                   AS certification,
    to_date(cert.expires)                                       AS expires_on,
    datediff(to_date(cert.expires), current_date)               AS days_left,
    size(e.manager_chain)                                       AS org_depth,
    e.manager_chain[0]                                          AS direct_manager,
    array_contains(e.manager_chain, 1001)                       AS reports_to_cto
FROM hr.employee_profile e
LATERAL VIEW OUTER inline(e.certifications) cert AS name, issued, expires
WHERE to_date(cert.expires) BETWEEN current_date AND date_add(current_date, 90);

-- Department pivot of headcount by tenure band, unpivoted back with stack() for reporting.
SELECT dept, band, headcount
FROM (
    SELECT
        dept,
        SUM(IF(tenure_years < 2, 1, 0))                         AS band_0_2,
        SUM(IF(tenure_years BETWEEN 2 AND 5, 1, 0))             AS band_2_5,
        SUM(IF(tenure_years > 5, 1, 0))                         AS band_5_plus
    FROM (SELECT DISTINCT emp_id, dept, tenure_years FROM tmp_skill_matrix) t
    GROUP BY dept
) p
LATERAL VIEW stack(3, '0-2', band_0_2, '2-5', band_2_5, '5+', band_5_plus) u AS band, headcount;

-- Quick data-quality sample.
SELECT emp_id, name, dept, hire_date
FROM hr.employee_profile TABLESAMPLE(BUCKET 1 OUT OF 10 ON rand()) s
WHERE hire_date IS NULL OR NOT hire_date RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$';
