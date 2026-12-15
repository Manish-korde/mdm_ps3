-- Apache Pig Script: Company-Wise Late-Response Percentage (Top 15, min 1,000 complaints)
-- Demonstrates: LOAD, FOREACH, GROUP, FILTER, COUNT, arithmetic, ORDER, LIMIT, STORE

complaints = LOAD '/cfpb/pig_input/complaints' USING PigStorage('\t') AS (company:chararray, timely_response:chararray);

cleaned = FOREACH complaints GENERATE
    (company IS NOT NULL AND TRIM(company) != '' ? TRIM(company) : 'Unknown') AS company,
    (timely_response IS NOT NULL ? LOWER(TRIM(timely_response)) : 'unknown') AS timely_response;

grouped = GROUP cleaned BY company;

stats = FOREACH grouped {
    late = FILTER cleaned BY timely_response == 'no';
    GENERATE
        group AS company,
        COUNT(cleaned) AS total_complaints,
        COUNT(late) AS late_complaints;
};

eligible = FILTER stats BY total_complaints >= 1000;

percentages = FOREACH eligible GENERATE
    company,
    total_complaints,
    late_complaints,
    ((double)late_complaints / (double)total_complaints) * 100.0 AS late_percentage;

ranked = ORDER percentages BY late_percentage DESC, late_complaints DESC;
top15 = LIMIT ranked 15;

STORE top15 INTO '/cfpb/pig_output/company_late_percentage' USING PigStorage('\t');
