# Jury Presentation Notes & Viva Preparation — CFPB Complaint Analysis (P3)

## 1. Problem Statement & Business Context
**Problem Statement P3:**
> *"A regulator wants to know which products and companies get the most complaints and which words appear in serious complaints."*

Financial regulators such as the Consumer Financial Protection Bureau (CFPB) receive millions of complaints annually. At this scale (15.4+ million records over three years), spreadsheet tools fail. Using distributed storage (**HDFS**), batch processing (**Java MapReduce**, **Apache Pig**), columnar warehousing (**ORC**, **Apache Hive**), and **PySpark**, we extract actionable regulatory insights: product bottlenecks, geographic hotspots, companies failing timely-response SLAs, monthly surges, and recurring themes in consumer narratives and monetary-relief disputes.

---

## 2. Dataset & Narrative Recovery (Key Technical Story for the Jury)
- **Live Source (`complaints.csv.zip`):** **19,836,189** total complaints (`2011-12-01` to `2026-12-12`), `5.609 GB` CSV.
- **3-Year Analysis Window:** **`2023-12-12` to `2026-12-12`** (**15,411,961** complaints, `4,502.67 MB` CSV).
- **Important Data Engineering Finding:** Per **CFPB CCDB Release 24 (September 2026)**, the CFPB discontinued publishing `Consumer complaint narrative` in the live `complaints.csv.zip` feed (leaving 15 columns). Rather than fabricating data or leaving Job 2 unexecuted, we identified and retrieved the official **CFPB FOIA Electronic Reading Room Narratives Archive** (17 ZIP exports covering Sept 2023–Aug 14, 2026; **2,323,440** unique `Complaint ID`s with **0 duplicates**), and left-joined them onto the 3-year dataset by `Complaint ID` — yielding **2,184,601 genuine matched narratives (14.17%)**.

---

## 3. Pipeline Architecture & Technologies Used
1. **Storage & Format Optimization (CSV -> Parquet / ORC):**
   - CSV (15 cols): `4,502.67 MB`
   - Snappy Parquet (16 cols incl. narratives): `1,136.88 MB` (`3.96x` smaller than structured-only CSV)
   - Snappy ORC (16 cols incl. narratives): `900.35 MB` (`5.00x` smaller than structured-only CSV)
   - All three formats verified at **15,411,961** rows.
2. **HDFS (Single-Node Pseudo-Distributed, Hadoop 3.3.6):**
   - `hdfs://localhost:9000`, `fsck` verified `HEALTHY` across 16 ORC blocks (`936,771,877` bytes).
   - Demonstrated custom `32 MB` block splitting on a `64 MB` file (`2 x 33,554,432` byte blocks) and replication behavior (`-setrep 2` produces under-replicated warning on 1 DataNode, then restored to `-setrep 1`).
3. **Java MapReduce Job 1 (`ProductStateCount`):**
   - Composite key `Product + \u001f + State`, `SumReducer` Combiner & Reducer, custom `ProductPartitioner` (routing all states of a product to the same reducer), custom `CFPB` counters.
   - `15,411,961` input rows -> Combiner reduced `15,411,961` map records to `9,811` intermediate records (`920.16 MB` -> `398.9 KB`) -> `658` final `(Product, State)` pairs in `35.10s`.
4. **Java MapReduce Job 2 (`NarrativeWordCount`):**
   - Processed `2,184,601` genuine narratives (`2.23 GB` text) in `318.56s`.
   - Emitted `173,389,766` meaningful word tokens (`190,670,540` stop/short/redacted `x+` tokens filtered), yielding `166,799` unique words.
5. **Apache Pig 0.18.0 (`late_response.pig`):**
   - Used 9 operators (`LOAD`, `FOREACH`, `GROUP`, `FILTER`, `COUNT`, floating-point division, `ORDER`, `LIMIT`, `STORE`) to rank companies with `>= 1,000` complaints by late-response percentage in `112.88s`.
6. **Apache Hive 3.1.3 (`cfpb_analysis.hql`):**
   - Year-partitioned external table `cfpb_analysis.complaints_external` (`2023`–`2026` partitions registered via `MSCK REPAIR TABLE`), materialized into managed ORC table `cfpb_analysis.complaints_managed`.
   - Demonstrated `CASE` response classification, `ROW_NUMBER() OVER (PARTITION BY product ...)` window ranking, `JOIN` with distinct state counts, and chronological monthly trend exports in `213.32s`.

---

## 4. Verified Results Answering the Five P3 Questions

1. **Top 10 Products & Top 10 Issues:**
   - **#1 Product:** *Credit reporting or other personal consumer reports* (**13,776,561** complaints — **89.39%** of all 3-year complaints), followed by *Debt collection* (**736,800**), *Credit card* (**263,806**), *Checking or savings account* (**226,651**), and *Money transfer, virtual currency, or money service* (**140,129**).
   - **#1 Issue:** *Incorrect information on your report* (**7,981,089**), followed by *Improper use of your report* (**3,160,260**) and *Problem with a company's investigation into an existing problem* (**2,597,127**).
2. **Top States by Complaint Volume:**
   - **Texas** (`2,329,889`), **Florida** (`2,207,998`), **California** (`1,425,294`), **Georgia** (`1,160,671`), and **New York** (`843,315`).
3. **Companies Responding Late Most Often (Min. 1,000 Complaints):**
   - **By Late-Response Percentage (Pig):** #1 *Servicer under contract with Federal Student Aid* (**100.00%**, `8,239 / 8,239`), #2 *Rent Recovery Solutions* (**55.51%**, `1,250 / 2,252`), #3 *Westcreek Financial* (**51.09%**, `564 / 1,104`), #4 *Professional Debt Mediation, Inc.* (**46.72%**, `491 / 1,051`), #5 *MOHELA* (**44.93%**, `11,734 / 26,114`).
   - **By Absolute Late-Response Count (Spark):** #1 *MOHELA* (**11,734** late out of `26,114`), #2 *Servicer under contract with Federal Student Aid* (**8,239**), #3 *CCS Financial Services, Inc.* (**3,730**), #4 *EdFinancial Services* (**1,302**), #5 *Rent Recovery Solutions* (**1,250**).
4. **Most Common Words in Monetary-Relief Narratives (37,857 genuine narratives):**
   - Top words shift sharply from credit-bureau terms toward banking/dispute transactions: **`account`** (`89,520`), **`bank`** (`57,699`), **`card`** (`56,006`), **`credit`** (`47,426`), **`payment`** (`28,050`), **`year`** (`27,698`), **`told`** (`26,910`), **`received`** (`26,568`), **`called`** (`23,719`), **`dispute`** (`22,906`), **`money`** (`21,803`), **`charges`** (`20,835`), **`fraud`** (`18,350`).
5. **Month-by-Month Complaint Trend (2023-12 to 2026-12):**
   - Volume grew strongly from `143,364` in `2024-01` to `303,982` in `2024-12`, `512,468` in `2025-12`, and peaked at **`734,682`** in **`2026-11`** (`2023-12` and `2026-12` are partial boundary months at `80,914` and `208,002`).

---

## 5. Speaking Outline for Jury Presentation
- **Introduction:** "Our project analyzes consumer complaints submitted to the CFPB over the latest three years (15.41 million complaints) to identify high-volume products, geographic hotspots, untimely corporate responders, and recurring terms in consumer narratives."
- **Data Preparation & Narrative Recovery:** "When inspecting the live `complaints.csv.zip`, we discovered CFPB Release 24 (September 2026) removed narratives from the live export. We traced and integrated the official CFPB FOIA Narratives Archive, cleanly joining 2.18 million genuine narratives by `Complaint ID` and compressing the dataset into Parquet and ORC (5x smaller than CSV)."
- **HDFS:** "We stored the ORC dataset in pseudo-distributed HDFS, verified block health via `fsck`, demonstrated a custom 32 MB block split, and observed single-DataNode replication behavior transparently."
- **Java MapReduce:** "We implemented both required jobs in Java: Job 1 counts Product-State pairs using a composite key, Combiner, and custom `ProductPartitioner`; Job 2 performs stop-word and PII-redaction (`x+`) filtered word counting across 2.18 million narratives."
- **Pig & Hive:** "Apache Pig ranked eligible companies (`>= 1,000` complaints) by late-response percentage, and Apache Hive created year-partitioned external and managed ORC tables to run `CASE` categorization, `ROW_NUMBER()` window rankings, joins, and chronological monthly trends."
- **Scale & Limitations:** "Benchmarking 100K rows (`5.98s`) against 15.41M rows (`35.10s`) showed throughput rising from 16.7K to 439K rows/sec. We transparently note our single-DataNode learning setup and the August 14, 2026 FOIA narrative cutoff."

---

## 6. Limitations & Future Work
- **Single-Node Environment:** HDFS runs with 1 DataNode (`dfs.replication=1`) and MapReduce uses `LocalJobRunner`; validates logic and I/O reduction, not multi-node network fault tolerance.
- **Narrative Cutoff:** Live complaints after August 14, 2026 carry `NULL` narratives under CFPB Release 24.
- **Volume vs. Market Share:** Large institutions naturally receive more raw complaints; normalizing by customer base/assets would add risk-adjusted context.
- **Future Work:** Multi-node YARN + HDFS cluster with Hive on Tez, company entity resolution across subsidiaries, and Spark MLlib topic modeling (LDA/embeddings) on the 2.18M narrative corpus.

---

## 7. Viva Questions & Concise Answers (All 30 Questions)

1. **What problem does the CFPB dataset help investigate?**  
   It helps regulators and analysts identify systemic consumer harm across financial products, companies, geographic regions, company timeliness/resolutions, and complaint text themes.
2. **Why select the latest three years?**  
   Older records (since 2011) reflect legacy products and regulatory rules. Focusing on the latest three years (`2023-12-12` to `2026-12-12`, 15.41M rows) captures current marketplace conditions while remaining large enough to require Big Data tools.
3. **What is HDFS?**  
   Hadoop Distributed File System — a fault-tolerant, append-oriented distributed filesystem designed to store large files across commodity hardware by splitting them into large blocks.
4. **What are NameNode and DataNode?**  
   NameNode is the master daemon managing the filesystem namespace, directory tree, and block-to-DataNode mappings; DataNode stores the actual data blocks on local disk and serves read/write requests.
5. **What is an HDFS block?**  
   The minimum contiguous storage unit in HDFS (default 128 MB in Hadoop 3, demonstrated as 32 MB in our 64 MB split test), allowing files larger than a single disk to be stored and processed in parallel.
6. **What is replication? Why is one DataNode a limitation?**  
   Replication stores multiple copies of each block (typically 3) across different DataNodes/racks for fault tolerance. With one DataNode, only 1 live replica can exist; setting `replication=2` flags blocks as under-replicated and cannot provide hardware fault tolerance.
7. **What does `fsck` validate?**  
   `hdfs fsck` checks filesystem health, reporting file sizes, block counts, block IDs, live replica counts, corrupt/missing blocks, and under/over-replicated blocks.
8. **Why ORC or Parquet instead of CSV?**  
   Columnar formats store data by column with lightweight compression (Snappy) and dictionary/RLE encoding, cutting storage 4x–5x+ and enabling column pruning & predicate pushdown so queries read only needed columns.
9. **Difference between ORC and Parquet?**  
   Both are columnar, but ORC (Optimized Row Columnar) is tightly integrated with Hive with rich min/max stripe indexes and achieved `900.35 MB` here, whereas Parquet is widely used across Spark/Data Lakes (`1,136.88 MB`) with strong nested-schema support.
10. **What are Mapper and Reducer?**  
    Mapper transforms input splits into intermediate `(key, value)` pairs in parallel; Reducer aggregates all values sharing the same sorted key after the shuffle phase into final output records.
11. **What is a Combiner?**  
    A mini-reducer running on map outputs before network shuffle. In Job 1, `SumReducer` as Combiner shrank `15,411,961` map outputs (`920.16 MB`) down to `9,811` records (`398.9 KB`) — a >99.9% shuffle reduction.
12. **What is a Partitioner?**  
    Determines which Reducer receives each intermediate key. Our custom `ProductPartitioner` hashes only the `Product` portion of `Product\u001fState` so all states for a given product go to the same reducer.
13. **What is a Hadoop counter?**  
    A distributed lightweight metric accumulated across tasks (e.g., `VALID_PRODUCT_STATE_ROWS`, `NARRATIVE_LINES`, `WORDS_EMITTED`) used to audit data quality and verify record reconciliation.
14. **Why Java MapReduce for this branch?**  
    Java is Hadoop's native API, providing compile-time type safety (`WritableComparable`), direct access to custom `Partitioner`, `Combiner`, and `Context.getCounter()` without Python Streaming serialization overhead.
15. **How does narrative word count work?**  
    Each narrative line is lowercased, tokenized by `[a-z]+`, filtered to remove tokens `<= 2` chars, stop words, and CFPB `x+` PII redaction masks, then summed via Combiner and Reducer.
16. **Why remove stop words?**  
    Common function words (*the*, *and*, *was*, *to*) dominate raw frequencies without conveying domain meaning; removing them surfaces actionable terms like *credit*, *account*, *fcra*, *dispute*, and *fraud*.
17. **What does Pig `GROUP` do?**  
    `GROUP cleaned BY company` collects all tuples sharing the same company into a nested bag (`cleaned`) per company key, enabling nested `FILTER` and `COUNT` inside `FOREACH`.
18. **How is late-response percentage calculated?**  
    `((double)late_complaints / (double)total_complaints) * 100.0`, where `late_complaints` counts normalized `LOWER(TRIM(timely_response)) == 'no'`.
19. **Why use a 1,000-complaint threshold?**  
    Prevents small-sample distortion (e.g., a company with 1 late out of 1 total complaint showing 100%) and focuses regulatory attention on statistically significant complaint volume.
20. **What is Hive partitioning and why partition by year?**  
    Partitioning splits a table into separate HDFS subdirectories by partition key (`year=2023`..`2026`). Queries filtering by year scan only matching folders (partition pruning).
21. **Difference between external and managed Hive tables?**  
    Managed tables (`complaints_managed`) store data in Hive's warehouse and delete both metadata and data on `DROP TABLE`. External tables (`complaints_external`) point to existing HDFS data (`/cfpb/hive/complaints_by_year`) and drop only metadata on `DROP TABLE`.
22. **What does `CASE` do?**  
    Conditional SQL expression mapping raw `company_response` strings into clean standardized categories (*Monetary Relief*, *Non-Monetary Relief*, *Closed with Explanation*, *In Progress*, *Untimely Response*, *Other or Unknown*).
23. **What does `ROW_NUMBER() OVER (PARTITION BY product ...)` do?**  
    Assigns a sequential rank `1, 2, 3...` to companies *independently within each product* ordered by complaint count descending, letting us extract the Top 5 companies per product in one query.
24. **Why use a Hive join?**  
    Demonstrates combining granular company-product counts with product-level distinct-state coverage (`COUNT(DISTINCT state)`) to show whether a company's complaints in a product are nationwide or localized.
25. **What does the monthly trend show?**  
    Steady growth from `143,364` complaints (`2024-01`) to `734,682` (`2026-11`), driven primarily by surging credit-reporting complaints (partial boundary months `2023-12` and `2026-12` have lower counts).
26. **How was sample versus full execution compared?**  
    Running the exact same `ProductStateCount` MapReduce job and `product_state_df` transformation on `100,000` rows took `5.98s` (`16,732.1 rows/s`, `522` combos), whereas `15,411,961` rows (154x larger) took `35.10s` (`439,095.6 rows/s`, `658` combos), showing JVM startup amortization.
27. **Why does local mode not prove cluster scalability?**  
    `LocalJobRunner` runs map/reduce threads inside one JVM on one machine without network shuffle, YARN container scheduling, or multi-node disk/rack distribution.
28. **What are the dataset limitations?**  
    (1) Complaints are self-reported and unverified by CFPB; (2) counts aren't normalized by company market share or state population; (3) post-Aug 14, 2026 complaints lack narratives due to CFPB Release 24; (4) `Credit reporting` accounts for 89.4% of volume, skewing aggregate metrics.
29. **How did you validate output counts?**  
    Verified row-count parity across CSV (`15,411,961`) = Parquet = ORC = MapReduce Job 1 `VALID_PRODUCT_STATE_ROWS` = sum of Job 1's 658 grouped combinations = sum of Hive's 4 year partitions = sum of Hive's 6 `CASE` categories, and cross-checked Pig's Top 15 against Spark identically.
30. **What would you improve in production?**  
    Run on a multi-node YARN + HDFS cluster (replication=3) with Hive on Tez/Spark, automate incremental daily ingestion from the CFPB API, normalize company subsidiary names, and run Spark NLP topic modeling on narratives.
