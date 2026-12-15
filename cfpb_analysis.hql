-- Apache Hive SQL Script: Year-Partitioned ORC Tables, CASE Classification, Window Ranking, Joins & Exports

SET hive.vectorized.execution.enabled=false;
SET hive.vectorized.execution.reduce.enabled=false;

CREATE DATABASE IF NOT EXISTS cfpb_analysis;
USE cfpb_analysis;

DROP TABLE IF EXISTS complaints_external;
CREATE EXTERNAL TABLE complaints_external (
    complaint_id STRING,
    date_received DATE,
    product STRING,
    issue STRING,
    company STRING,
    state STRING,
    company_response STRING,
    timely_response STRING,
    has_narrative INT
)
PARTITIONED BY (year INT)
STORED AS ORC
LOCATION '/cfpb/hive/complaints_by_year';

MSCK REPAIR TABLE complaints_external;
SHOW PARTITIONS complaints_external;

DROP TABLE IF EXISTS complaints_managed;
CREATE TABLE complaints_managed
STORED AS ORC
AS
SELECT complaint_id, date_received, product, issue, company, state, company_response, timely_response, has_narrative, year
FROM complaints_external;

-- 1. Yearly partition verification
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/yearly_counts'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT CAST(year AS STRING), CAST(COUNT(*) AS STRING) AS total_complaints
FROM complaints_external
GROUP BY year
ORDER BY year;

-- 2. Response category classification using CASE
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/response_categories'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    CASE
        WHEN lower(trim(company_response)) = 'closed with monetary relief' THEN 'Monetary Relief'
        WHEN lower(trim(company_response)) = 'closed with non-monetary relief' THEN 'Non-Monetary Relief'
        WHEN lower(trim(company_response)) = 'closed with explanation' THEN 'Closed with Explanation'
        WHEN lower(trim(company_response)) = 'in progress' THEN 'In Progress'
        WHEN lower(trim(company_response)) = 'untimely response' THEN 'Untimely Response'
        ELSE 'Other or Unknown'
    END AS response_category,
    CAST(COUNT(*) AS STRING) AS total_complaints
FROM complaints_managed
GROUP BY
    CASE
        WHEN lower(trim(company_response)) = 'closed with monetary relief' THEN 'Monetary Relief'
        WHEN lower(trim(company_response)) = 'closed with non-monetary relief' THEN 'Non-Monetary Relief'
        WHEN lower(trim(company_response)) = 'closed with explanation' THEN 'Closed with Explanation'
        WHEN lower(trim(company_response)) = 'in progress' THEN 'In Progress'
        WHEN lower(trim(company_response)) = 'untimely response' THEN 'Untimely Response'
        ELSE 'Other or Unknown'
    END
ORDER BY COUNT(*) DESC;

-- 3. Top 5 companies within each product using ROW_NUMBER() window function
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/top_companies_by_product'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT product, company, CAST(total_complaints AS STRING), CAST(company_rank AS STRING)
FROM (
    SELECT product, company, total_complaints,
           ROW_NUMBER() OVER (PARTITION BY product ORDER BY total_complaints DESC) AS company_rank
    FROM (
        SELECT product, company, COUNT(*) AS total_complaints
        FROM complaints_managed
        GROUP BY product, company
    ) company_product
) ranked
WHERE company_rank <= 5
ORDER BY product, company_rank;

-- 4. Join query: company-product volume joined with distinct state coverage per product
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/product_company_state_join'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT c.product, c.company, CAST(COUNT(*) AS STRING) AS company_product_complaints, CAST(s.product_state_count AS STRING)
FROM complaints_managed c
JOIN (
    SELECT product, COUNT(DISTINCT state) AS product_state_count
    FROM complaints_managed
    WHERE state IS NOT NULL AND trim(state) <> ''
    GROUP BY product
) s
ON c.product = s.product
GROUP BY c.product, c.company, s.product_state_count
ORDER BY COUNT(*) DESC
LIMIT 20;

-- 5. Export Top 10 Products
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/top_products'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT product, CAST(COUNT(*) AS STRING) AS total_complaints
FROM complaints_managed
WHERE product IS NOT NULL AND trim(product) <> ''
GROUP BY product
ORDER BY COUNT(*) DESC
LIMIT 10;

-- 6. Export Top 10 Issues
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/top_issues'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT issue, CAST(COUNT(*) AS STRING) AS total_complaints
FROM complaints_managed
WHERE issue IS NOT NULL AND trim(issue) <> ''
GROUP BY issue
ORDER BY COUNT(*) DESC
LIMIT 10;

-- 7. Export Top 15 States
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/top_states'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT state, CAST(COUNT(*) AS STRING) AS total_complaints
FROM complaints_managed
WHERE state IS NOT NULL AND trim(state) <> ''
GROUP BY state
ORDER BY COUNT(*) DESC
LIMIT 15;

-- 8. Export Chronological Monthly Trend
INSERT OVERWRITE DIRECTORY '/cfpb/hive_outputs/monthly_trend'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT date_format(date_received, 'yyyy-MM') AS complaint_month, CAST(COUNT(*) AS STRING) AS total_complaints
FROM complaints_managed
WHERE date_received IS NOT NULL
GROUP BY date_format(date_received, 'yyyy-MM')
ORDER BY complaint_month;
