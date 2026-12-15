# CFPB Consumer Complaint Analysis (BDA End-Semester Project — P3)

Analysis of the **Consumer Financial Protection Bureau (CFPB) Consumer Complaint Database** across the latest three-year period using **HDFS**, **Java Hadoop MapReduce**, **Apache Pig**, **Apache Hive**, **PySpark**, and **Python** visualizations.

## Problem Statement (P3)
> *A regulator wants to know which products and companies get the most complaints and which words appear in serious complaints.*

Required analytical questions:
1. Which are the top 10 products and issues?
2. Which states have the most complaints?
3. Which companies respond late most often (minimum 1,000 complaints)?
4. Which words are most common in complaints that end with monetary relief?
5. How has the number of complaints changed month by month?

---

## Repository & Deliverables Structure
- [CFPB_Consumer_Complaint_Analysis_Repaired.ipynb](file:///c:/Users/manis/OneDrive/Desktop/mdm/CFPB_Consumer_Complaint_Analysis_Repaired.ipynb) — Repaired, clean-kernel-executed notebook with inline outputs, tables, and visualizations after every major stage.
- [CFPB_Consumer_Complaint_Analysis_Repaired.html](file:///c:/Users/manis/OneDrive/Desktop/mdm/CFPB_Consumer_Complaint_Analysis_Repaired.html) — Standalone HTML export for browser/jury viewing.
- [CFPB_Consumer_Complaint_Analysis_Corrected (1).backup.ipynb](file:///c:/Users/manis/OneDrive/Desktop/mdm/CFPB_Consumer_Complaint_Analysis_Corrected%20(1).backup.ipynb) — Unmodified backup of the original notebook.
- [cfpb_java/ProductStateCount.java](file:///c:/Users/manis/OneDrive/Desktop/mdm/cfpb_java/ProductStateCount.java) — Java MapReduce Job 1 (Composite key, Combiner, `ProductPartitioner`, custom counters).
- [cfpb_java/NarrativeWordCount.java](file:///c:/Users/manis/OneDrive/Desktop/mdm/cfpb_java/NarrativeWordCount.java) — Java MapReduce Job 2 (Lowercase tokenization, stop-word & `x+` PII-redaction removal, Combiner, custom counters).
- [late_response.pig](file:///c:/Users/manis/OneDrive/Desktop/mdm/late_response.pig) — Apache Pig script computing company-wise late-response percentage (min 1,000 complaints).
- [cfpb_analysis.hql](file:///c:/Users/manis/OneDrive/Desktop/mdm/cfpb_analysis.hql) — Apache Hive SQL creating year-partitioned external and managed ORC tables, `CASE` classification, `ROW_NUMBER()` window ranking, joins, and trend exports.
- `outputs/figures/` — All 12 exported jury-quality charts (`fig_01_*.png` .. `fig_12_*.png`).
- `outputs/tables/` — Exported CSV result tables from Spark, MapReduce, Pig, Hive, and validation checks.
- `logs/` — Full execution logs for Hadoop MapReduce, Pig, Hive, HDFS `fsck`, and clean-kernel `nbconvert`.
- [JURY_PRESENTATION_NOTES.md](file:///c:/Users/manis/OneDrive/Desktop/mdm/JURY_PRESENTATION_NOTES.md) — Presentation narrative, architecture walkthrough, limitations, and answers to 30 viva questions.
- [EXECUTION_VALIDATION_REPORT.md](file:///c:/Users/manis/OneDrive/Desktop/mdm/EXECUTION_VALIDATION_REPORT.md) — Stage-by-stage PASS/FAIL/BLOCKED validation report with verified counts, timings, and counters.

---

## Root-Cause Diagnosis: Missing `Consumer complaint narrative`
1. The live bulk export (`https://files.consumerfinance.gov/ccdb/complaints.csv.zip`) contains **15 structured columns** and omits `Consumer complaint narrative` because **CFPB CCDB Release 24 (September 2026)** retired live publication of consumer complaint narratives and visualizations (`https://cfpb.github.io/api/ccdb/release-notes.html`).
2. Previously published complaints containing narratives (December 1, 2011 through **August 14, 2026**) remain officially archived in the **CFPB FOIA Electronic Reading Room** (`https://www.consumerfinance.gov/foia-requests/foia-electronic-reading-room/cfpb-consumer-complaint-database-narratives-archive/`).
3. The repaired pipeline retrieves the 17 official FOIA archive exports covering September 2023–August 2026, validates zero duplicate `Complaint ID`s, and left-joins genuine `Consumer complaint narrative` text onto the 3-year live dataset by `Complaint ID`.

---

## Setup & Execution Steps (WSL2 Ubuntu / Linux or Google Colab)

### Option A: Local Execution in WSL2 Ubuntu (24.04 LTS)
1. **Prerequisites:**
   - Java 17 (for PySpark 4.x) and JDK 8 (Amazon Corretto 8 / OpenJDK 8, for Hadoop 3.3.6, Apache Pig 0.18.0, and Apache Hive 3.1.3).
   - Python 3.12+ virtual environment with `pyspark`, `pandas`, `matplotlib`, `seaborn`, `requests`, `nbconvert`, `ipykernel`.
2. **Tools Layout (`~/cfpb_project/tools/`):**
   - `hadoop-3.3.6`
   - `pig-0.18.0`
   - `apache-hive-3.1.3-bin` (with Guava JAR aligned to Hadoop 3.3.6's `guava-27.0-jre.jar` and `hive.vectorized.execution.enabled=false`)
   - `amazon-corretto-8.*`
3. **Run End-to-End from Clean Kernel:**
   ```bash
   /home/manis/cfpb_project/venv/bin/jupyter-nbconvert \
     --to notebook --execute --ExecutePreprocessor.timeout=-1 \
     --output CFPB_Consumer_Complaint_Analysis_Repaired.ipynb \
     CFPB_Consumer_Complaint_Analysis_Repaired.ipynb
   ```
4. **Export HTML:**
   ```bash
   /home/manis/cfpb_project/venv/bin/jupyter-nbconvert \
     --to html CFPB_Consumer_Complaint_Analysis_Repaired.ipynb
   ```

### Option B: Google Colab
Upload `CFPB_Consumer_Complaint_Analysis_Repaired.ipynb` to Google Colab (`Runtime -> Run all`). The notebook automatically detects `COLAB_RELEASE_TAG`, uses `/content` as `BASE_DIR`, downloads the datasets and Big Data binaries if absent, and executes all stages top-to-bottom.
