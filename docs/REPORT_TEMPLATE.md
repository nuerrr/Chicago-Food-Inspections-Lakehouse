# Chicago Food Inspections Spark Lakehouse

- **Student** [Name and ID]
- **Course** Big Data Engineering with Apache Spark
- **Submission date** [Date]
- **Git revision** [Commit hash]
- **Execution environment** [Databricks Free Edition Serverless, Spark version, run date]

The code and methodology are documented below. Items marked **Pending** require evidence from the Databricks run. Replace the markers before submitting the completed report.

## 1. Dataset

- **Source** City of Chicago Food Inspections, dataset `4ijn-s7e5`. [Portal and data dictionary](https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5/about_data)
- **Source snapshot** [Actual download date and SHA-256. Refer to README for the supplied snapshot.]
- **Scope** [Full export or subset, filtering predicate if any, source row count, minimum and maximum inspection dates.]
- **Explicit schema** [Paste the notebook 02 source schema and explain why source fields are strings. Include the corrupt-record field, parsed date and partition year.]
- **Evidence** [Snapshot metadata and schema output from notebook 02.]

## 2. CSV-to-Parquet and format comparison

Describe the CSV options, date parsing, year partition rule and the Snappy and Gzip writes. Include a short code excerpt from notebook 02 or 00 and evidence of the `inspection_year=...` layout.

| Variant | Data files | Bytes | MiB | Fraction of CSV |
| --- | ---: | ---: | ---: | ---: |
| Source CSV | Pending | Pending | Pending | Pending |
| Snappy, year partitioned | Pending | Pending | Pending | Pending |
| Gzip, year partitioned | Pending | Pending | Pending | Pending |
| Snappy, flat | Pending | Pending | Pending | Pending |

| Query | CSV trials and median (s) | Snappy Parquet trials and median (s) | CSV / Parquet median | Equivalent output evidence |
| --- | --- | --- | --- | --- |
| Q1: count by inspection year | Pending | Pending | Pending | Pending |
| Q2: count by result in the selected year | Pending | Pending | Pending | Pending |
| Q3: top 20 facility and risk groups by failure count | Pending | Pending | Pending | Pending |

**Compression comparison** [Add Snappy and Gzip Q2 trials, medians, bytes saved, and any measured trade-off. Both are year-partitioned.]

**Plans and interpretation** [Provide formatted CSV and Parquet plans. Explain observed column selection, filters, scans and any partition filtering. Explain what the measured time includes and observed variance. Cite output or figure IDs.]

## 3. Lakehouse and Delta operations

Describe the path from raw CSV through Parquet into Bronze, Silver and Gold. Include each table's grain, an example of its schema, and a code excerpt for a write or transformation.

| Check | Count or observation | Evidence |
| --- | --- | --- |
| Bronze rows | Pending | Notebook 03 reconciliation |
| Silver rows and unique inspection IDs | Pending | Notebook 03 assertions |
| Invalid rows by reason | Pending | Notebook 03 quality review |
| Duplicate losers | Pending | Notebook 03 quality review |
| Optional missing fields | Pending | Notebook 03 optional field summary |
| In-memory fixture results | Pending | Notebook 03 asserted cases |
| Bronze = Silver + reviewed rows | Pending | Notebook 03 reconciliation |

Explain how blank text, types, dates, outcomes, optional fields and duplicates are handled. If the review table is empty, show the real reconciliation and use the explicitly synthetic fixture to demonstrate rejection and duplicate logic.

| Delta operation | Evidence to insert | What to explain |
| --- | --- | --- |
| APPEND | [Before and after rows, WRITE/Append history] | Two distinct Silver rows appended to the demo table |
| MERGE | [Key, matched update, inserted row, history metrics] | Business key and when the branches execute |
| Schema evolution | [Before/after schema and values] | New `source_note` added with per-write `mergeSchema`; existing rows have null |
| Time Travel | [Historical version and current output] | Old shape, count, and value; current shape, count, and value |
| Table history | [Operations, versions, timestamps, relevant parameters/metrics] | Which operation caused each change |
| Constraint | [Property, named failure, stable version/count] | How `positive_inspection_id` protects the table |

## 4. KPIs, outcomes, and violations

| KPI | Definition | Actual value |
| --- | --- | --- |
| Inspections | Silver inspection rows after validation and deduplication | Pending |
| Decision inspections | Pass + Fail + Pass with Conditions | Pending |
| Pass rate | Pass / decision inspections | Pending |
| Fail rate | Fail / decision inspections | Pending |
| Conditional pass rate | Pass with Conditions / decision inspections | Pending |
| Reported violation text rate | Nonblank violation text / Silver inspections | Pending |
| Distinct licenses | Count of distinct non-null positive license numbers | Pending |

- **Outcome analysis** [Attach monthly trend and risk/facility results with counts and denominators. Summarize non-decision outcomes separately.]
- **Violation analysis** [Attach parsing coverage, top codes by era, and fail-versus-pass prevalence. Explain the 2018-07-01 procedure change, distinct inspection/code grain, and descriptive interpretation.]
- **Finding 1, time** [Compare two eligible months from E1. Include failed counts, decision counts, both rates, and the percentage-point difference. Cite your evidence.]
- **Finding 2, risk** [Compare two risk levels from E2. Give counts, rates, rule era, and the difference. Cite your evidence.]
- **Finding 3, violations** [Use a code from E3. Give the recorded prevalence in failures and other decisions, both denominators, and the percentage-point difference. Cite your evidence.]

See the [independent local profile](LOCAL_VALIDATION.md) for three actual source-snapshot comparisons. Attach the corresponding Gold outputs and confirm them in the workspace before submitting the Spark report.

## 5. Incremental processing and optimization

| Batch | Inspection dates | Incoming | Invalid | Within-batch duplicates | Silver total after write |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 initial | Before 2018-07-01, plus unparseable dates | Pending | Pending | Pending | Pending |
| 2 incremental | 2018-07-01 through 2021-12-31 | Pending | Pending | Pending | Pending |
| 3 incremental | 2022-01-01 onward | Pending | Pending | Pending | Pending |

**Replay evidence** [Add the before/after Bronze and Silver versions and the row-equivalence assertion for replayed batch 2. Explain that a new version can hold identical contents. Show global winner parity and the final uniqueness check.]

| Optimization | Before trials and median (s) | After trials and median (s) | Before / after median | Plan or profile evidence |
| --- | --- | --- | --- | --- |
| A: flat vs year-partitioned Snappy | Pending | Pending | Pending | Pending |
| B: join strategy or pre-aggregation fallback | Pending | Pending | Pending | Pending |

For A, describe the year filter, files or bytes scanned if available, and where the predicate appears in each formatted plan. For B, identify which branch ran and compare the actual before-and-after join, shuffle, or aggregation placement. Include exact plan evidence, result equivalence, and an interpretation of the observed timings.

## 6. Reproducibility and evidence

- [Report registration details, compute environment, chosen settings, source hash, and repository commit.]
- [Insert relevant code snippets, schemas, measured tables, plan excerpts and screenshots with captions and notebook numbers.]
- [Explain limits of the measurement, including warm state and source changes. Use Query Profile metrics if available.]
- [Confirm the Git repository contains source, configuration, and run instructions, with no dataset or generated lakehouse files.]
