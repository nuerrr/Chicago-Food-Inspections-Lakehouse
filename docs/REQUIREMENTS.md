# Assignment requirement cross-check

Based on both pages of *Chicago Food Inspections: Spark Lakehouse Pipeline*. “Implemented” means code or a named document exists. The listed Databricks evidence remains pending until the notebooks run.

| PDF section | Requirement | Implementation | Evidence status |
| --- | --- | --- | --- |
| 1 | City of Chicago dataset; full data or documented subset; download date and selected date range | README and snapshot helper; notebook 02 registers file metadata and date range. | Full existing CSV profiled locally. Databricks manifest pending. |
| 2.1 | Load CSV with explicit Spark schema | Notebook 00 defines 17 source string fields and `_corrupt_record`; 02 checks header and displays schema. | Actual header matched locally. Workspace schema output pending. |
| 2.2 | Convert CSV to Parquet and partition appropriately | Notebook 02 writes year partitions and verifies row equivalence. | Volume writes and assertions pending. |
| 2.3 | At least three equivalent analytical queries on both formats | Shared Q1–Q3 and per-variant ordered equality assertions in 00/02. | Workspace query outputs pending. |
| 2.4 | Compare storage and query execution times; relevant plans | Notebook 02 prints byte totals, data file counts, trials/medians and formatted plans. | Source CSV bytes verified locally. Parquet bytes, work timings and plans pending. |
| 2.5 | Test at least two Parquet compression options | Notebook 02 writes Snappy and Gzip with identical year layout; compares storage and Q2 timings. | Workspace codec outputs pending. |
| 3.1 | Ingest Parquet into Bronze Delta | Notebook 03 writes batch slices of persisted Snappy Parquet into Bronze. | Workspace Bronze table and history pending. |
| 3.2 | Clean Silver, missing fields, duplicates, types, inconsistencies, useful violation parsing | Notebook 03 derives typed fields, standardizes labels and applies a deterministic winner; 05 parses and aggregates violations. | Workspace outputs pending. |
| 3.3 | Gold tables or views for analytics and KPIs | Notebook 05 persists Gold KPIs, outcomes, parsing coverage and violation patterns. | Workspace Gold results pending. |
| 3.4 | Data quality checks and retained invalid records or validation results | Notebook 03 retains quality review rows and reasons, reconciles counts, verifies uniqueness and runs a separate synthetic fixture. | Independent raw quality profile complete. Workspace reconciliation pending. |
| 3.5 | APPEND, MERGE, Time Travel, schema evolution, history, constraint or validation | Notebook 04 executes all operations on a separate Delta demo table; 03 also merges Silver and inspects production history. | Delta operation and constraint evidence pending in Databricks. |
| 4.1 | Define and calculate at least four KPIs | Notebook 05 and report template define seven KPIs. | Measured Gold values pending. |
| 4.2 | Analyze Pass, Fail and Pass with Conditions by time, risk, facility type or location | Notebook 05 produces time, risk and facility comparisons, plus all outcomes. | Workspace results pending. |
| 4.3 | Analyze common violations and failure patterns | Notebook 05 produces top codes by rule era and recorded prevalence contrast. | Workspace results pending. |
| 4.4 | At least three evidence-supported findings | Notebook 05 produces E1–E3 evidence tables; the report template links the independent profile. | Three findings verified against the local CSV. Gold output and report evidence pending. |
| 5.1 | Three date-based batches; initial and two incremental loads | Notebook 03 processes three disjoint windows, appends new logical slices to Bronze via selective replacement and upserts Silver. | Windows checked against the local full CSV. Delta outputs pending. |
| 5.2 | Rerunning a batch creates no duplicates | Notebook 03 replays batch 2 and checks both full row multisets against historical Delta versions. | Workspace replay evidence pending. |
| 5.3 | Before/after performance for at least two optimizations | Notebook 06 compares year pruning and broadcast hints, with a pre-aggregation fallback when needed. | Measured runs and branch choice pending. |
| 5.4 | Use `explain("formatted")` and explain differences | Notebooks 02 and 06 emit plans; report template asks for observed operators and impact. | Runtime plans and explanations pending. |
| 6 | Git source, configuration and run instructions; exclude raw and generated files | Notebooks, configuration, downloader, README and `.gitignore` in a local Git repo. | Repository and exclusions checked locally. |
| 6 | Report covers every task with code, schema, output, history, DQ, plans, timings, storage, screenshots where useful, and explanations | Report template and screenshot/evidence checklist. | Template ready. Completed report and screenshots require the Databricks outputs. |
