# Local validation and independent evidence

## Inspected source

The project's configured input is the existing `week 12\export.csv` from the City of Chicago. A full streaming scan and a SHA-256 calculation verified the file independently of Databricks. The recorded download date of 2026-12-10 UTC comes from the supplied local file timestamps.

| Property | Observed locally |
| --- | --- |
| Raw bytes | 357,921,318 |
| Rows after header | 319,688 |
| Inspection range | 2010-01-04 to 2026-12-09 |
| Header | Inspection ID, DBA Name, AKA Name, License #, Facility Type, Risk, Address, City, State, Zip, Inspection Date, Inspection Type, Results, Violations, Latitude, Longitude, Location |
| Field widths and dates | Every record parsed as 17 fields in Python's CSV reader. All dates used MM/DD/YYYY. |
| Essential quality | Zero invalid or repeated inspection IDs. Every record had a parseable in-range date and a source outcome recognized by the pipeline. |
| Optional quality | 90,405 blank violation texts, 5,365 blank facility types, 1,066 records missing each coordinate, 90 blank risks, 42 blank ZIPs, 19 blank license numbers. The risk label `All` occurred 91 times and maps to Unknown. |
| Raw date batches | 172,879, 57,839 and 88,970 rows |
| SHA-256 | `6db491bbc03791edc0a276fc62b94a279ef3a38e54c044aeb34b777cb6cddde2` |

## Three findings from the local CSV

The repository's streaming [profile script](../scripts/profile_snapshot.py) reproduced these figures from the original export. Decision rates use Pass, Fail and Pass with Conditions. The comparisons are descriptive and use inspections on or after the July 2018 procedure change. Capture the matching E1–E3 tables in Databricks for the final report.

| Evidence | Finding | Supporting counts and rates |
| --- | --- | --- |
| E1 · Time | August 2023 had the highest recorded failure rate among eligible months, and December 2024 had the lowest. The gap was 11.04 percentage points. | August 2023: 414 failures / 1,492 decisions = 27.75%. December 2024: 216 / 1,293 = 16.71%. Eligibility requires at least 100 decisions and excludes the first and last observed months. |
| E2 · Risk | Risk 3 had a 2.98-point higher observed failure rate than Risk 1. The groups had different inspection volumes and may have different inspection mixes. | Risk 3: 1,631 / 6,372 = 25.60%. Risk 1: 22,232 / 98,298 = 22.62%. Risk 2: 4,137 / 18,452 = 22.42%. |
| E3 · Violations | Code 38 had the largest failure-versus-pass prevalence gap among newer-era codes recorded in at least 20 failures. The gap was 39.44 points. | Code 38 appeared in 13,235 of 28,001 failures (47.27%) and 7,446 of 95,125 passes or conditional passes (7.83%). Repeated appearances of the same code in one inspection count once. |

The independent full-export counts were 165,527 Pass, 61,535 Fail and 47,284 Pass with Conditions among 274,346 decisions. The local profile counted 229,283 inspections with recorded violation text and 49,467 distinct positive license numbers.

```powershell
python .\scripts\profile_snapshot.py ..\export.csv
```

## What was tested

| Check | Status |
| --- | --- |
| Notebook source and Python cell syntax | Seven notebook sources compiled successfully. Shared notebook names and the import order were checked. |
| Download helper | A mocked download verified file and JSON metadata creation, SHA-256, and refusal to overwrite an existing snapshot. |
| Independent source profile | Completed against the full downloaded file in read-only mode. |
| Local Spark 3.5.7 transformations | Synthetic rows checked Silver rejects, duplicate ranking, normalization, ANSI-safe date conversions, quoted multiline CSV parsing, and Gold KPI/violation logic. The scratch test supplied SQL literal rows in place of a Python worker and used temporary views in place of managed Delta writes. |
| Local Spark Parquet reads and queries | Compared full row contents and Q1–Q3 results against Snappy and Gzip fixtures written with PyArrow. Verified the local formatted plan contains a Q2 year partition filter and checked result parity for both optimization experiments. |
| Local Spark output writes | The Windows scratch Spark runtime lacked Hadoop's native Windows helpers. Validation of the notebooks' own Parquet writes remains pending on Serverless. |
| Databricks execution | Pending. This includes full dataset conversion and timings, managed Delta writes and operations, replay and constraint evidence, Gold table confirmation, optimization plans and timing evidence, and screenshots. |

The independent source findings above use actual local data. The report's Databricks-specific values remain blank until the workspace produces evidence.
