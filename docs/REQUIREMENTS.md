# Assignment requirement cross-check

Based on both pages of *Chicago Food Inspections: Spark Lakehouse Pipeline*. The [verified run results](VERIFIED_RESULTS.md) summarize the December 10, 2026 Databricks run. The separate report contains the captured outputs.

| PDF section | Requirement | Implementation | Evidence status |
| --- | --- | --- | --- |
| 1 | City of Chicago dataset; full data or documented subset; download date and selected date range | README and snapshot helper; notebook 02 registers file metadata and date range. | Verified by local profile and Databricks manifest. |
| 2.1 | Load CSV with explicit Spark schema | Notebook 00 defines 17 source string fields and `_corrupt_record`; 02 checks header and displays schema. | Verified by code and displayed schema. |
| 2.2 | Convert CSV to Parquet and partition appropriately | Notebook 02 writes year partitions and verifies row equivalence. | Verified by successful conversion, row parity and year-group output. |
| 2.3 | At least three equivalent analytical queries on both formats | Shared Q1–Q3 and per-variant ordered equality assertions in 00/02. | Verified paired timings and result sizes. Explicit Q1 and Q2 parity were captured. Q3 completion was reported. |
| 2.4 | Compare storage and query execution times; relevant plans | Notebook 02 prints byte totals, data file counts, trials/medians and formatted plans. | Verified storage totals and timings. The report documents visible and missing plan portions. |
| 2.5 | Test at least two Parquet compression options | Notebook 02 writes Snappy and Gzip with identical year layout; compares storage and Q2 timings. | Verified Snappy/Gzip size, timing and Q2 parity. |
| 3.1 | Ingest Parquet into Bronze Delta | Notebook 03 writes batch slices of persisted Snappy Parquet into Bronze. | Verified Bronze batches and reconciliation. |
| 3.2 | Clean Silver, missing fields, duplicates, types, inconsistencies, useful violation parsing | Notebook 03 derives typed fields, standardizes labels and applies a deterministic winner; 05 parses and aggregates violations. | Verified production reconciliation, synthetic tests and Gold code analysis. |
| 3.3 | Gold tables or views for analytics and KPIs | Notebook 05 persists Gold KPIs, outcomes, parsing coverage and violation patterns. | Verified KPI, outcome and violation output. |
| 3.4 | Data quality checks and retained invalid records or validation results | Notebook 03 retains quality review rows and reasons, reconciles counts, verifies uniqueness and runs a separate synthetic fixture. | Verified zero real reviews and four fixture rejects. |
| 3.5 | APPEND, MERGE, Time Travel, schema evolution, history, constraint or validation | Notebook 04 executes all operations on a separate Delta demo table; 03 also merges Silver and inspects production history. | Verified by demo rows, metrics, version snapshots, the expected CHECK error and history. |
| 4.1 | Define and calculate at least four KPIs | Notebook 05 and report template define seven KPIs. | Verified Gold totals and seven KPI definitions. |
| 4.2 | Analyze Pass, Fail and Pass with Conditions by time, risk, facility type or location | Notebook 05 produces time, risk and facility comparisons, plus all outcomes. | Verified monthly/risk summaries and outcome counts by era. |
| 4.3 | Analyze common violations and failure patterns | Notebook 05 produces top codes by rule era and recorded prevalence contrast. | Verified common codes and failure-prevalence differences. |
| 4.4 | At least three evidence-supported findings | Notebook 05 produces E1–E3 evidence tables; the report template links the independent profile. | Three findings verified from Databricks counts. |
| 5.1 | Three date-based batches; initial and two incremental loads | Notebook 03 processes three disjoint windows, appends new logical slices to Bronze via selective replacement and upserts Silver. | Verified all three batch totals and Silver growth. |
| 5.2 | Rerunning a batch creates no duplicates | Notebook 03 replays batch 2 and checks both full row multisets against historical Delta versions. | Verified full Bronze and Silver row parity and zero affected Silver rows. |
| 5.3 | Before/after performance for at least two optimizations | Notebook 06 compares year pruning and broadcast hints, with a pre-aggregation fallback when needed. | Verified both timing experiments and equality checks. |
| 5.4 | Use `explain("formatted")` and explain differences | Notebooks 02 and 06 emit plans; report template asks for observed operators and impact. | See the report for the observed operators and any evidence limitations. |
| 6 | Git source, configuration and run instructions; exclude raw and generated files | Notebooks, configuration, downloader, README and `.gitignore` in a local Git repo. | Verified source and documentation only in the local submission repository. |
| 6 | Report covers every task with code, schema, output, history, DQ, plans, timings, storage, screenshots where useful, and explanations | Report template and screenshot/evidence checklist. | See the separate Word and PDF reports and their numbered exhibits. |
