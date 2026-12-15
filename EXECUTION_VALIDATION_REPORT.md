# Execution & Validation Report — CFPB Consumer Complaint Analysis (P3)

**Validation Timestamp:** 2026-12-13T05:48:10Z (clean-kernel end-to-end `nbconvert --execute` completion)  
**Notebook Executed:** [CFPB_Consumer_Complaint_Analysis_Repaired.ipynb](file:///c:/Users/manis/OneDrive/Desktop/mdm/CFPB_Consumer_Complaint_Analysis_Repaired.ipynb)  
**HTML Export:** [CFPB_Consumer_Complaint_Analysis_Repaired.html](file:///c:/Users/manis/OneDrive/Desktop/mdm/CFPB_Consumer_Complaint_Analysis_Repaired.html) (2,169,529 bytes)  
**Total Clean-Kernel Wall Time:** 25m 15s (`2026-12-13T05:22:56Z` to `2026-12-13T05:48:10Z`)  
**Code Cells Executed:** 21 / 21 (`Errors: 0`, `Inline Figures: 12`)

---

## 1. Execution Environment & Software Versions

| Component | Verified Version / Details |
| :--- | :--- |
| **Host / OS** | Windows 11 + WSL2 Ubuntu 24.04.4 LTS (`923 GB` free on `/`) |
| **Python** | Python `3.12.3` (virtual environment `/home/manis/cfpb_project/venv`) |
| **PySpark / Pandas** | PySpark `4.3.0`, Pandas `3.1.2`, Matplotlib `3.11.2`, Seaborn `0.13.2`, nbconvert `7.18.0` |
| **Java (Spark / System)** | OpenJDK `17.0.21.1` |
| **Java (Hadoop / Pig / Hive)** | Amazon Corretto JDK `8` (`1.8.0_514`, `/home/manis/cfpb_project/tools/amazon-corretto-8.514.01.1-linux-x64`) |
| **Apache Hadoop** | `3.3.6` (Pseudo-distributed single-node HDFS `hdfs://localhost:9000` + `LocalJobRunner`) |
| **Apache Pig** | `0.18.0` (`-x mapreduce`) |
| **Apache Hive** | `3.1.3` (Embedded Derby metastore, `mr` engine, Guava aligned to `guava-27.0-jre.jar`, `hive.vectorized.execution.enabled=false`) |

---

## 2. Stage-by-Stage Validation Matrix

| Stage | Status | Elapsed (s) | Verified Output / Evidence |
| :--- | :--- | ---: | :--- |
| **Stage 1–2: Preflight & Python Deps** | **PASS** | — | Verified WSL2 Linux storage (`923 GB` free), Java 17, Python 3.12, and visualization libraries. |
| **Stage 3A: Live CFPB Download & Header Audit** | **PASS** | 0.02 | Audited `complaints.csv.zip` (`0.352 GB`) and extracted `complaints.csv` (`5.609 GB`): confirmed **15 columns**, `Consumer complaint narrative` absent from live export (`narrative_in_live=False`) per CFPB Release 24 (Sept 2026). |
| **Stage 3B: Official CFPB FOIA Narratives Retrieval** | **PASS** | 4.60 | Verified 17 official FOIA export ZIPs (`CCDB_Export_5` through `CCDB_Export_21`, Sept 2023–Aug 14, 2026) yielding **2,323,440 unique `Complaint ID`s** with **0 duplicates** and **0 conflicts**, sharded into 16 parallel CSVs (`foia_narratives_shards/`). |
| **Stage 4: Source Dataset Inspection** | **PASS** | 20.31 | Scanned `complaints.csv`: **19,836,189** total source rows spanning `2011-12-01` to `2026-12-12`. |
| **Stage 5: Filter Latest 3 Years** | **PASS** | 173.86 | Dynamic 3-year window **`2023-12-12` to `2026-12-12`**: **15,411,961** records (`4.397 GB` / `4,502.67 MB` CSV). |
| **Stage 6: Spark Load & FOIA Narrative Join** | **PASS** | 20.72 | Loaded 15-col CSV (`15,411,961` base rows) and left-joined sharded FOIA narratives on `Complaint ID` -> **16-column DataFrame**. |
| **Stage 7: Parquet & ORC Conversion** | **PASS** | 137.58 | CSV (`4,502.67 MB`, 15 cols) vs Snappy Parquet (`1,136.88 MB`, 16 cols, `3.96x` smaller) vs Snappy ORC (`900.35 MB`, 16 cols, `5.00x` smaller). Verified exact count parity (`15,411,961` rows) and **2,184,601 matched genuine narratives (14.17%)**. Saved `fig_01_storage_comparison.png`. |
| **Stage 8: Hadoop & HDFS Startup** | **PASS** | 47.39 | NameNode & DataNode active (`jps`), `fs.defaultFS=hdfs://localhost:9000`, safe mode OFF. |
| **Stage 9: HDFS Upload, `fsck`, Block Size & Replication** | **PASS** | 91.08 | Uploaded ORC (`936,771,877` bytes across 17 files including `_SUCCESS`, 16 data blocks). `fsck`: `Status: HEALTHY`, 1 DataNode. Demonstrated `dfs.blocksize=33554432` (64 MB test file -> 2 blocks of `33,554,432` bytes). Demonstrated `-setrep 2` -> `2` under-replicated blocks (`50.0%` missing replicas on 1 DataNode), restored to `-setrep 1`. |
| **Stage 10: Consolidated MapReduce Input Prep** | **PASS** | 116.82 | Prepared `/cfpb/mapreduce_input/product_state` (`15,411,961` rows, `796,860,898` bytes) and `/cfpb/mapreduce_input/narratives` (`2,184,601` rows, `2,230,980,503` bytes). Preserved 2-column `product_state_df`. |
| **Stage 11: Java MapReduce Compilation** | **PASS** | 2.07 | Compiled `ProductStateCount.java` and `NarrativeWordCount.java` against `hadoop classpath` into `cfpb-mapreduce.jar`. |
| **Stage 12: Java MapReduce Job 1 (`ProductStateCount`)** | **PASS** | 35.10 | `Map input records=15,411,961`, `VALID_PRODUCT_STATE_ROWS=15,411,961`, `Combine input -> output = 15,411,961 -> 9,811`, `Reduce output records=658`, `Failed Shuffles=0`, `Bytes Written=23,160`. Grouped sum reconciled (`15,411,961 == 15,411,961`). Saved `fig_02`..`fig_04`. |
| **Stage 13: Java MapReduce Job 2 (`NarrativeWordCount`)** | **PASS** | 318.56 | `NARRATIVE_LINES=2,184,601`, `WORDS_EMITTED=173,389,766`, `STOP_OR_SHORT_TOKENS=190,670,540`, `Combine input -> output = 174,876,291 -> 2,145,682`, `Reduce output records=166,799` unique words, `Failed Shuffles=0`, `Bytes Written=2,097,607`. Zero `x+` PII-redaction artifacts. Saved `fig_05`. |
| **Stage 14: Apache Pig Late-Response Analysis** | **PASS** | 112.88 | Executed `late_response.pig` (`-x mapreduce`, 9 operators, `>= 1,000` complaints threshold). Top 15 matched Spark ground-truth identically (`#1: Servicer under contract with Federal Student Aid = 100.00% (8,239/8,239)`). Saved `fig_06`. |
| **Stage 15: Apache Hive Partitioned ORC & SQL** | **PASS** | 213.32 | Created `cfpb_analysis.complaints_external` (4 partitions: `2023=80,914`, `2024=2,734,252`, `2025=5,442,914`, `2026=7,153,881`; sum=`15,411,961`) and `cfpb_analysis.complaints_managed` (ORC). Executed `CASE`, `ROW_NUMBER() OVER (PARTITION BY product ...)`, `JOIN`, and 8 HDFS exports. Saved `fig_07`..`fig_10`. |
| **Stage 16: Five P3 Analytical Questions (incl. Q4)** | **PASS** | — | Answered Q1–Q5 explicitly. Q4 analyzed **37,857** genuine monetary-relief narratives (`account`: `89,520`, `bank`: `57,699`, `card`: `56,006`). Saved `fig_11`. |
| **Stage 17: Scale Test (100K Sample vs Full)** | **PASS** | 5.98 | `100,000` sample -> `522` combos in `5.98s` (`16,732.1 rows/s`) vs Full `15,411,961` -> `658` combos in `35.10s` (`439,095.6 rows/s`). Saved `fig_12`. |
| **Stage 18: Final Summary & Export** | **PASS** | — | Saved `final_stage_validation_summary.csv` and exported standalone HTML. |

**Failed Stages:** None (`0`).  
**Blocked Stages:** None (`0`) — Job 2 and Q4 were unblocked legitimately using the official CFPB FOIA Narratives Archive (`2,184,601` genuine matched 3-year narratives through August 14, 2026).

---

## 3. Root Causes Diagnosed & Repaired During Project

1. **Missing `Consumer complaint narrative` in `complaints.csv.zip`:** Confirmed CFPB Release 24 (Sept 2026) removed narratives from the live export (15 columns). Retrieved 17 official CFPB FOIA Narratives Archive ZIPs (16 columns, 2.32M unique IDs) and left-joined by `Complaint ID` (`2,184,601` matched 3-year narratives).
2. **Duplicate/conflicting MapReduce prep cells (old Sections 12 & 15) and broken Scale Test:** Consolidated into one authoritative Stage 10 keeping `product_state_df` as a 2-column DataFrame (`product`, `state`) so Stage 17 executes cleanly.
3. **Faulty Hadoop counter regex:** Replaced early-match regex with final-summary `Counters:` block parser after `completed successfully`.
4. **Missing `top_states` definition & incomplete state lookup:** Added complete 50-state + DC + US territories + military mail codes (`AE`, `AP`, `AA`) + `Unknown` lookup dictionary.
5. **Variable-length CFPB PII redaction tokens (`xxxxxxxx`):** Initial Job 2 test showed `xxxxxxxx` (`732,180` occurrences) slipping past `"xxxx"`/`"xx"` literal checks; added `^x+$` regex filter in both `NarrativeWordCount.java` and Q4 PySpark code.
6. **Spark 4.3 `zstd` ORC vs. Hive 3.1.3 incompatibility & Guava/Heap/Vectorization bugs:**
   - Forced `.option("compression", "snappy")` on Hive year-partitioned ORC output.
   - Aligned `hive/lib/guava-19.0.jar` to Hadoop 3.3.6's `guava-27.0-jre.jar`.
   - Set `hdfs dfs -chmod 777 /tmp/hive /user/hive/warehouse`.
   - Increased Hive client heap (`HADOOP_HEAPSIZE=2048`, `mapreduce.task.io.sort.mb=32`).
   - Disabled Hive 3.1.3 vectorized string execution (`hive.vectorized.execution.enabled=false`, `hive.vectorized.execution.reduce.enabled=false`) to eliminate `StringColumnVector` slicing corruption in `CASE` / `GROUP BY`.

---

## 4. Log & Artifact Inventory
- Logs: [clean_kernel_nbconvert.log](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/clean_kernel_nbconvert.log), [cfpb_fsck_report.txt](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/cfpb_fsck_report.txt), [job1_product_state.log](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/job1_product_state.log), [job2_narrative_word_count.log](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/job2_narrative_word_count.log), [job1_sample_100k.log](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/job1_sample_100k.log), [pig_late_response.log](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/pig_late_response.log), [hive_execution.log](file:///c:/Users/manis/OneDrive/Desktop/mdm/logs/hive_execution.log).
- Tables: 20 CSV files in `outputs/tables/`.
- Figures: 12 PNG charts (`fig_01` through `fig_12`) in `outputs/figures/`.
