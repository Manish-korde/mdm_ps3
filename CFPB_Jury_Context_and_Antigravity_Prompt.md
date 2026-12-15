# CFPB Consumer Complaint Analysis

## Jury Context and Antigravity Execution Brief

**Project:** Big Data Analytics End-Semester Project P3\
**Notebook:**
`C:\Users\manis\OneDrive\Desktop\mdm\CFPB_Consumer_Complaint_Analysis_Corrected (1).ipynb`\
**Dataset:** CFPB Consumer Complaint Database\
**Goal:** Repair, execute, validate and prepare the complete notebook
for a jury presentation.

------------------------------------------------------------------------

# 1. Project problem statement

The assignment's P3 problem statement is:

> A regulator wants to know which products and companies get the most
> complaints and which words appear in serious complaints.

Dataset: CFPB Consumer Complaint Database\
Official page:
https://www.consumerfinance.gov/data-research/consumer-complaints/\
Assignment download: `complaints.csv.zip`\
Common download endpoint used in the notebook:
https://files.consumerfinance.gov/ccdb/complaints.csv.zip

Use the **latest three years** for the main analysis. Calculate and
print the actual date window based on the source data and execution
date. Never claim a date range or record count that has not been
verified.

## Required P3 workflow

### A. Dataset and HDFS

1.  Download and unzip the CFPB dataset.
2.  Select the latest three years.
3.  Upload data to HDFS.
4.  Convert to Parquet or ORC.
5.  Compare CSV and columnar storage sizes and verify record counts.

### B. Java Hadoop MapReduce

This is a computer/allied branch project. MapReduce must be implemented
in **Java**, not Python Streaming.

**Job 1:** Count complaints per Product-State combination, then derive
totals by product and by state. Include a Combiner and a Partitioner or
counters as required. Validate malformed/valid records and final Hadoop
counters.

**Job 2:** Word count over the actual `Consumer complaint narrative`
field. Normalize, tokenize, lowercase, remove common English stop words
and count remaining words. Include useful counters. Do not substitute
another field or fabricate narratives.

### C. Apache Pig

For each company calculate total complaints, complaints where
`Timely response? = No`, and late-response percentage:

`late percentage = late complaints / total complaints * 100`

Rank the top 15 companies by late-response percentage. The current
notebook uses a minimum 1,000-complaint eligibility threshold. Verify
and label this consistently. Demonstrate at least six Pig operators; the
intended script uses LOAD, GROUP, FILTER, FOREACH, ORDER, LIMIT and
STORE, plus COUNT and arithmetic.

### D. Apache Hive

-   Create year-partitioned data.
-   Use CASE to classify company responses.
-   Rank companies within each product using a window function such as
    `ROW_NUMBER() OVER (PARTITION BY product ...)`.
-   Demonstrate external and managed tables.
-   Use ORC or Parquet.
-   Demonstrate joins, grouping and aggregation.

The notebook intends to create `cfpb_analysis.complaints_external` and
`cfpb_analysis.complaints_managed`. Verify actual partitions, row counts
and query results.

### E. Assignment questions

Answer all five: 1. Which are the top 10 products and issues? 2. Which
states have the most complaints? 3. Which companies respond late most
often (minimum 1,000 complaints)? 4. Which words are most common in
complaints that end with monetary relief? 5. How has the number of
complaints changed month by month?

At least three charts are required. For jury quality, include clear
charts after each major job, not merely one chart dump at the end.

------------------------------------------------------------------------

# 2. Current notebook structure

The current notebook has these broad sections:

1.  Runtime/storage verification
2.  Python dependencies
3.  Download/extract dataset
4.  Dataset inspection
5.  Filter latest three years
6.  Spark load
7.  Parquet and ORC conversion
8.  Hadoop installation/configuration
9.  HDFS startup
10. HDFS directories and ORC upload
11. HDFS fsck, replication and block-size demonstration
12. MapReduce input preparation
13. Java MapReduce Job 1 source
14. Java MapReduce Job 2 source
15. Java compilation and input preparation
16. Execute Job 1
17. Parse Job 1 output
18. Execute Job 2 19--20. Pig installation and analysis 21--24. Hive
    preparation, installation, tables and query outputs 25--30.
    Analytical questions and visualizations
19. Sample-versus-full scale test 32--33. Final summary and conclusion

Inspect the actual `.ipynb` file and every cell. Do not rely solely on
this outline.

------------------------------------------------------------------------

# 3. Verified execution history and known bugs

## Job 1: Java Product-State MapReduce PASSED in Colab

Input: `/cfpb/mapreduce_input/product_state`\
Output: `/cfpb/output/product_state_counts`

The user's actual Hadoop job log reported: - Map input records:
15,411,961 - Map output records: 15,411,961 - Reduce output records:
658 - `VALID_PRODUCT_STATE_ROWS`: 15,411,961 - Failed shuffles: 0 -
Bytes written: 23,160 - Wrapper-measured elapsed time: approximately
71.39 seconds

A Python counter parser displayed incorrect values because it matched an
earlier task-level counter rather than the final job summary. Fix it.
Trust the final Hadoop job summary, not the faulty regex output.

The composite key contains a Unit Separator (`\u001f`) between Product
and State. Hadoop TextOutputFormat separates key and value using a tab.

The user confirmed this Spark parser works and returns exactly 658
combinations:

``` python
from pyspark.sql import functions as F

mapreduce_output_path = "hdfs://localhost:9000/cfpb/output/product_state_counts"
raw_output = spark.read.text(mapreduce_output_path)

product_state_result = (
    raw_output
    .withColumn("parts", F.split("value", "\t"))
    .withColumn("product_state", F.split(F.col("parts")[0], "\u001f"))
    .select(
        F.col("product_state")[0].alias("Product"),
        F.col("product_state")[1].alias("State"),
        F.col("parts")[1].cast("long").alias("Complaint_Count")
    )
    .filter(
        F.col("Product").isNotNull() &
        F.col("State").isNotNull() &
        F.col("Complaint_Count").isNotNull()
    )
)

product_state_result.show(20, truncate=False)
print("Total product-state combinations:", product_state_result.count())
```

The user successfully generated top-10 product and state charts and a
Product-State heatmap. State labels initially appeared as two-letter
codes. Improve the final chart with a complete state/territory mapping
and safe handling for unknown jurisdiction codes.

## Job 2: Narrative Word Count NOT COMPLETE

The job failed with:

`InvalidInputException: Input path does not exist: hdfs://localhost:9000/cfpb/mapreduce_input/narratives`

The HDFS input directory was never created because the notebook could
not find `Consumer complaint narrative`.

The observed ORC schema contained only these 15 columns:

-   Date received
-   Product
-   Sub-product
-   Issue
-   Sub-issue
-   Company public response
-   Company
-   State
-   ZIP code
-   Tags
-   Submitted via
-   Date sent to company
-   Company response to consumer
-   Timely response?
-   Complaint ID

It did **not** contain `Consumer complaint narrative`.

A later diagnostic also printed:

`Narrative column: None`

for the loaded Spark DataFrame `complaints`.

The current notebook has a structural bug: - Section 12 attempts to
select the narrative field from `df_orc`, which fails if absent. -
Section 15 contains duplicate input preparation and conditionally skips
narrative upload. - Section 18 still runs Job 2 unconditionally. - Hive
preparation and monetary-relief narrative analysis also depend on the
narrative column. - The final summary assumes Job 2 metrics exist.

**Do not patch only the missing HDFS directory. Fix the root cause at
the source-data stage.**

Required diagnosis: 1. Inspect the raw downloaded ZIP's CSV header. 2.
Inspect the extracted CSV header. 3. Inspect the filtered CSV header. 4.
Inspect Spark's schema. 5. Compare exact column names, including
whitespace, BOM, punctuation and case. 6. Determine whether the current
official CFPB export omits narratives, whether the wrong CSV was
downloaded, or whether filtering/CSV parsing loses the field. 7. Check
official CFPB documentation/current export behavior if necessary. 8. If
narratives are available from a documented official source, retrieve
them legitimately and join by a stable key such as Complaint ID.
Validate join coverage and duplicate IDs. 9. If narratives are
unavailable, mark Job 2 and the monetary-relief narrative question as
BLOCKED and document the evidence. Do not fabricate data or claim
completion.

## Other risks to audit

-   Duplicate product/state and narrative input preparation in Sections
    12 and 15. Consolidate into one authoritative stage.
-   Hive unconditionally references the narrative column.
-   Monetary-relief word analysis assumes narratives exist.
-   Scale test must use the same transformations for sample and full
    data.
-   HDFS uses a single DataNode and replication factor 1. A temporary
    factor 2 demonstration does not prove multi-node redundancy.
-   Verify actual block size from fsck output, not only from the upload
    command.
-   Check HDFS paths before every job.
-   Ensure Java compiles against the actual Hadoop classpath.
-   Clean only the relevant output path before reruns.
-   Fix final Hadoop counter parsing.
-   Pig should normalize `Timely response?` and handle null/unknown
    values safely.
-   Confirm Pig ranks percentage and that the separate analytical
    question reports late-response counts with the 1,000-complaint
    threshold.
-   Verify Hive partitions are registered and SQL is compatible with the
    installed Hive version.
-   Sort monthly results chronologically.
-   Ensure final summary never references missing variables from
    failed/blocked stages.
-   Old notebook outputs are not proof of current success. Restart and
    run from a clean kernel.

------------------------------------------------------------------------

# 4. Jury presentation requirements

## Story to communicate

The project investigates CFPB complaints to understand: - Which
financial products attract the most complaints. - Which states report
the most complaints. - Which companies have more late responses. - How
company responses are categorized. - How complaint volume changes over
time. - What complaint narratives discuss, if genuine narrative data is
available.

## Pipeline diagram

``` text
CFPB complaints.csv.zip
          |
          v
Extract, inspect, select latest 3 years
          |
          v
Cleaned CSV / Spark DataFrame
          |
          +-------------------------+
          |                         |
          v                         v
      HDFS storage             Parquet / ORC
          |                         |
          +------------+------------+
                       |
          +------------+------------+
          |                         |
          v                         v
 Java MapReduce Job 1         Java MapReduce Job 2
 Product-State counts         Narrative word count
          |                         |
          +------------+------------+
                       |
                       v
                 Analytical outputs
                       |
             +---------+---------+
             |                   |
             v                   v
          Apache Pig           Apache Hive
       Late-response %       Year partitions,
       by company             CASE categories,
                              company ranking,
                              joins/aggregations
             |                   |
             +---------+---------+
                       |
                       v
              Python visualizations
                       |
                       v
               Findings and limits
```

If Job 2 is blocked, visibly label that branch BLOCKED. Never depict an
unexecuted job as successful.

## Charts to include after each major stage

### After Job 1

-   Top 10 products by complaint count: horizontal bar chart.
-   Top 10 states with full state names: horizontal bar chart.
-   Product-State heatmap for top 8 products and top 10 states.
-   KPI/result table: input records, grouped combinations, elapsed time,
    reducer output and counters.

### After Job 2, only if it succeeds on real narratives

-   Top 20/30 words after stop-word removal.
-   Optional word cloud as supplementary only.
-   Narrative records, words emitted, unique words and elapsed time.

### After Pig

-   Top 15 companies by late-response percentage.
-   Table with company, total complaints, late complaints and
    percentage.
-   Label the minimum complaint threshold.

### After Hive

-   Top 10 products.
-   Top 10 issues.
-   Top states.
-   Company response category distribution.
-   Monthly complaint trend.
-   Top companies within each product (table or focused chart).
-   Monetary-relief narrative words only if narratives are verified.

### Chart quality

-   Descriptive titles, axis labels and units.
-   Thousands separators.
-   Readable labels and tick marks.
-   Intentional sorting.
-   Consistent colors for related concepts.
-   Avoid overcrowded monthly labels.
-   One to three sentences below each chart interpreting actual results.
-   Save chart files in `outputs/figures/`.
-   Do not invent findings.

## Jury-ready deliverables

Create: 1. Repaired notebook. 2. Executed notebook with visible outputs,
if execution permits. 3. HTML export, if possible. 4. README with setup
and execution steps. 5. `JURY_PRESENTATION_NOTES.md` with problem,
dataset, pipeline, tools, results, limitations, future work and viva
preparation. 6. `outputs/figures/` and `outputs/tables/`. 7.
`EXECUTION_VALIDATION_REPORT.md` with stage statuses, logs, versions,
counts and timings. 8. Preserve original notebook backup, Java sources,
Pig script and Hive SQL.

------------------------------------------------------------------------

# 5. Antigravity task: execute the full notebook, not just advise

You are a senior data engineer, Hadoop/Spark developer, notebook
debugger and academic project reviewer.

**Work on this exact notebook:**

`C:\Users\manis\OneDrive\Desktop\mdm\CFPB_Consumer_Complaint_Analysis_Corrected (1).ipynb`

The user has created a project folder and placed the current incorrect
notebook there.

## Operating rules

1.  Inspect the entire notebook, every markdown/code cell, outputs,
    execution counts, imports, variables and dependencies.
2.  Back up the original before editing.
3.  Edit the notebook directly. Do not ask the user to find cells or
    paste snippets manually.
4.  Build a dependency map and identify duplicate or conflicting cells.
5.  Diagnose the narrative issue from the actual source ZIP/CSV before
    patching.
6.  Preserve all P3 requirements: Java MapReduce, HDFS, Pig, Hive,
    latest-three-year analysis and five analytical questions.
7.  Do not fabricate data, narratives, counters, timings, charts or
    conclusions.
8.  A cell with old output is not proof it currently works.
9.  Use idempotent cells and deterministic paths.
10. Avoid rerunning expensive successful stages unnecessarily during
    debugging, but perform a clean-kernel end-to-end validation after
    repairs where feasible.
11. Clearly label each stage PASS, FAIL, BLOCKED or NOT RUN.
12. Keep explanations understandable to a B.Tech student presenting to a
    jury.

## Phase A: environment preflight

Inspect Windows version, free disk space, Python, Jupyter, Java, Hadoop,
Spark/PySpark, Pig, Hive, WSL2 and Docker.

This notebook uses Linux paths such as `/content`, Linux shell commands
and Hadoop daemons. Do not blindly run it in native Windows PowerShell.

Choose a Linux-compatible environment: - WSL2 Ubuntu if installed and
suitable. - Otherwise a working Linux Docker environment. - If neither
exists, prepare a Google Colab-compatible notebook and clearly report
that local execution prerequisites are missing.

Check existing installations before downloading/installing a large
stack. Record versions.

## Phase B: audit all cells

Check: - CFPB ZIP download validity and CSV headers. - Latest-three-year
filtering and preservation of all columns. - Spark CSV options for
quoted/multiline text. - ORC/Parquet schemas, sizes and row counts. -
HDFS startup and filesystem URI. - HDFS paths before jobs. - Java
compilation and Hadoop classpath. - MapReduce output delimiters and
parsers. - Pig schema, null handling and rankings. - Hive partitions,
table locations and SQL compatibility. - Every analytical question's
source and output. - Final summary variable dependencies.

Create a stage execution plan before changing code.

## Phase C: fix the narrative issue at its source

The known failure is a missing `/cfpb/mapreduce_input/narratives`
directory because `Consumer complaint narrative` is absent from the
currently loaded data.

Inspect raw ZIP, extracted CSV, filtered CSV and Spark schema
independently. Check exact headers, BOM, whitespace, punctuation and
case. Determine whether the official current source actually supplies
the field. Consult official CFPB documentation if necessary.

If narratives are available from a documented official source, obtain
them and join using Complaint ID, then validate match rate and duplicate
IDs.

If narratives are not available, report the limitation and mark
dependent work BLOCKED. Never synthesize narratives or silently
substitute another column.

Fix all dependent stages together: - MapReduce input preparation. - Job
2 execution guard. - Hive source schema. - Monetary-relief word
analysis. - Final summary.

## Phase D: run and validate every major job

For every stage: 1. Run preflight checks. 2. Execute it. 3. Check
process return code. 4. Verify output path and schema. 5. Validate
counts and plausibility. 6. Capture time and counters. 7. Display a
result table. 8. Generate a relevant chart. 9. Add a short
interpretation grounded in actual output.

### Job 1

Preserve and revalidate Java Product-State MapReduce. Verify
valid/malformed counters, map/reduce records, Combiner activity,
Partitioner behavior, 658-like grouped output count where data/version
match, and that grouped counts reconcile with eligible input records.

Generate top-products, top-states, heatmap and KPI/counter summary.

### Job 2

Run only with real narrative data. Validate input record count, HDFS
path, job status, `NARRATIVE_LINES`, `WORDS_EMITTED`, unique words and
top words. If source data is unavailable, mark BLOCKED.

### Pig

Validate company grouping, normalized timely-response values, total/late
counts, threshold, percentages and top-15 ordering. Generate a
percentage chart and detail table.

### Hive

Validate year directories, external table, partition registration,
managed ORC table, CASE categories, window ranking, joins and
aggregations. Ensure monthly trend is chronological. Generate product,
issue, state, response-category, monthly-trend and company-ranking
outputs.

### Five analytical questions

Produce explicit answer sections with actual values. Do not use
unfiltered data for some answers and filtered data for others without
explaining it. The 1,000-complaint threshold must be applied to the
late-response company question. Narrative answers require real narrative
text.

## Phase E: infrastructure and scale evidence

Report: - HDFS directory structure and `dfs -count`. - `fsck` results. -
Actual block size. - Replication factor and what changes. -
Single-DataNode limitations. - Sample-versus-full execution times and
counters for the same job.

Do not claim multi-node performance from local mode.

## Phase F: presentation-ready notebook

Every major job must have: - Objective. - Input. - Processing
explanation. - Technology used. - Execution evidence. - Output table. -
Chart. - Short interpretation. - Limitations if any.

Add architecture diagram, data dictionary, pipeline overview, final
findings, limitations, future work and viva notes. Keep charts
projector-readable and debug noise out of the main presentation flow.

## Phase G: clean-kernel run

1.  Save a new repaired notebook; do not overwrite the only original.
2.  Restart kernel/runtime.
3.  Execute cells in order.
4.  Verify no dependency on stale variables.
5.  Confirm current outputs for successful cells.
6.  Mark blocked/failed/not-run stages explicitly.
7.  Verify exported charts/tables.
8.  Export HTML if possible.
9.  Save a validation report with timestamp, environment versions,
    status, record counts and timings.

If full execution is too expensive, use a documented staged strategy. Do
not silently skip stages or present old outputs as current execution.

## Phase H: final files

Inside the project folder create: -
`CFPB_Consumer_Complaint_Analysis_Repaired.ipynb` -
`CFPB_Consumer_Complaint_Analysis_Repaired.html` if export succeeds -
`README.md` - `JURY_PRESENTATION_NOTES.md` -
`EXECUTION_VALIDATION_REPORT.md` - `outputs/figures/` -
`outputs/tables/` - `logs/`

Preserve the original notebook backup, Java source files, Pig script and
Hive SQL.

## Final report to the user

Report exact paths and: 1. Stages passed. 2. Stages failed or blocked.
3. Whether Job 2 ran on genuine complaint narratives. 4. Actual date
window and record count. 5. Actual timings and Hadoop counters. 6.
Whether a clean-kernel full run succeeded. 7. Any action genuinely
required from the user.

Do not claim "everything works" unless a clean-kernel run proves it.

------------------------------------------------------------------------

# 6. Suggested jury speaking structure

**Introduction:**\
"Our project analyzes consumer complaints submitted to the Consumer
Financial Protection Bureau. We aim to identify products and companies
receiving high complaint volumes, geographic patterns, company response
performance and recurring themes in complaint narratives."

**Data preparation:**\
"We downloaded the CFPB dataset, selected the latest three years,
inspected and cleaned the data, and converted it into a columnar format
such as ORC or Parquet. We compared storage sizes and record counts."

**HDFS:**\
"We used HDFS to demonstrate file storage, filesystem checks, block size
and replication configuration. The implementation runs in a single-node
learning environment, so it demonstrates HDFS operations but not
production multi-node fault tolerance."

**MapReduce:**\
"We implemented the required aggregation jobs in Java. The first groups
complaints by product and state using a composite key, Combiner and
custom Partitioner. The second counts words in complaint narratives
after stop-word removal, if genuine narrative data is available."

**Pig:**\
"We grouped complaints by company, counted total and untimely responses,
calculated late-response percentages and ranked companies."

**Hive:**\
"We used year-partitioned ORC data and Hive SQL to classify company
responses with CASE, rank companies within each product and perform
joins and aggregations."

**Results and limitations:**\
"We present the results from executed outputs and transparently report
data availability and single-node execution limitations."

------------------------------------------------------------------------

# 7. Likely viva questions

Prepare correct, concise answers to: 1. What problem does the CFPB
dataset help investigate? 2. Why select the latest three years? 3. What
is HDFS? 4. What are NameNode and DataNode? 5. What is an HDFS block? 6.
What is replication? Why is one DataNode a limitation? 7. What does fsck
validate? 8. Why ORC or Parquet instead of CSV? 9. Difference between
ORC and Parquet? 10. What are Mapper and Reducer? 11. What is a
Combiner? 12. What is a Partitioner? 13. What is a Hadoop counter? 14.
Why Java MapReduce for this branch? 15. How does narrative word count
work? 16. Why remove stop words? 17. What does Pig GROUP do? 18. How is
late-response percentage calculated? 19. Why use a 1,000-complaint
threshold? 20. What is Hive partitioning and why partition by year? 21.
Difference between external and managed Hive tables? 22. What does CASE
do? 23. What does ROW_NUMBER with PARTITION BY product do? 24. Why use a
Hive join? 25. What does the monthly trend show? 26. How was sample
versus full execution compared? 27. Why does local mode not prove
cluster scalability? 28. What are the dataset limitations? 29. How did
you validate output counts? 30. What would you improve in production?

------------------------------------------------------------------------

# 8. Source basis and integrity rules

Assignment requirements above are based on the supplied **BDA End
Semester Problem Statements** document, P3: Consumer Complaint Analysis
(CFPB).

Notebook structure and code risks are based on inspection of the
uploaded current notebook's Python representation. Successful Job 1
metrics and the failed Job 2 path are based on the user's actual
execution output.

**Non-negotiable:** - No fabricated CFPB records or narratives. - No
fabricated counters or runtimes. - No claimed Pig/Hive/MapReduce success
without execution evidence. - No stale notebook output treated as
proof. - No fake HDFS path or empty output presented as a completed
job. - Distinguish PASS, FAIL, BLOCKED and NOT RUN. - Preserve the
assignment's technologies and terminology. - Explain limitations rather
than hiding them.

**Definition of done:** A clear, reproducible, clean-kernel-tested
notebook aligned with P3, with verified outputs and presentation-quality
visualizations after each major job, plus an honest report of any
remaining blocked requirement.
