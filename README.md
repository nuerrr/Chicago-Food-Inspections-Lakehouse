# Chicago Food Inspections Spark Lakehouse

Apache Spark project for the City of Chicago Food Inspections dataset (ID `4ijn-s7e5`). It compares CSV and Parquet, loads an incremental Delta Lake pipeline, and analyzes outcomes and violations. Run the notebooks on **Databricks Free Edition with Serverless compute**.

```text
export.csv → year-partitioned Parquet → Bronze Delta → Silver Delta → Gold Delta
                                                        └─ quality_review
```

## 1. Source and snapshot

Use the existing `week 12\export.csv`. The supplied configuration is set for that full, unfiltered snapshot.

| Locally verified source property | Value |
| --- | --- |
| Download date (UTC) | 2026-12-10 |
| File size | 357,921,318 bytes |
| Data records, excluding header | 319,688 |
| Inspection dates | 2010-01-04 through 2026-12-09, inclusive |
| SHA-256 | `6db491bbc03791edc0a276fc62b94a279ef3a38e54c044aeb34b777cb6cddde2` |

Use PowerShell from the project folder to verify the existing file.

```powershell
Get-FileHash -Algorithm SHA256 -LiteralPath '..\export.csv'
```

For a fresh snapshot, download the full CSV to the ignored `data\` directory from the [official CSV export](https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD), or run the helper from this repository. The helper records the UTC download timestamp, file size, and SHA-256 in a JSON sidecar. Confirm the selected range from notebook 02. See the [City dataset documentation](https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5/about_data).

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\Download-Snapshot.ps1
```

A documented substitute snapshot can be used when resources are limited. Keep all headers in their original order, include data in each of the three date windows, include the benchmark year and at least one failed inspection, and record the filtering predicate. Preserve quoted CSV fields by using a CSV-aware tool if preparing a subset. For the three findings, retain enough dates and decision outcomes to support comparisons.

## 2. Import and run manually

1. In Databricks, open **Workspace**, open your user folder, and create a folder named **Chicago_Food_Inspections_Lakehouse**. Open it, choose **⋯ → Import → File**, and import the seven `.py` files under [notebooks](notebooks/) individually into that same folder. These are Databricks source notebooks. Keep their names unchanged. If the UI shows an extension in the notebook title, confirm the shared notebook's displayed name is `00_Config` so `%run ./00_Config` resolves. [Notebook import guide](https://docs.databricks.com/aws/en/notebooks/notebook-export-import)
2. In **Catalog**, find your writable Unity Catalog workspace catalog. In `00_Config`, set `CATALOG` to its exact name for reproducibility, or leave it blank if the notebook's default catalog is the correct one. The defaults `SCHEMA = "chicago_food_lakehouse"` and `VOLUME = "lakehouse_files"` isolate project tables and files. Leave the filename, date, and benchmark year as supplied for the existing snapshot.
3. Open `01_Setup`. In the compute selector, choose **Serverless** or connect to the default Serverless resource. Run **Run all**. Save the printed upload path. The notebook creates the project schema, managed volume, and `raw` folder. Use your workspace catalog and a schema where you can create tables and volumes. [Serverless notebooks](https://docs.databricks.com/aws/en/compute/serverless/notebooks)
4. In **Catalog**, open the same catalog, then **chicago_food_lakehouse → Volumes → lakehouse_files → raw**. Choose **Upload to this volume** or **Upload files**. Check that the selected destination ends in `/lakehouse_files/raw`, then upload the existing `week 12\export.csv`. Keep its original name. If using **+ New → Add or upload data → Upload files to a volume**, select this same nested destination. [Volume uploads](https://docs.databricks.com/aws/en/volumes/volume-files)
5. For each notebook from 02 through 06, connect to Serverless and run **Run all**. Wait for the notebook to finish before opening the next. Capture outputs alongside the [evidence checklist](docs/EVIDENCE_CHECKLIST.md). Notebook 00 is loaded automatically by the numbered notebooks.
6. Fill out the [report template](docs/REPORT_TEMPLATE.md) using the actual output. The [assignment cross-check](docs/REQUIREMENTS.md) maps each PDF requirement to its implementation and evidence.

| Notebook | Run and record |
| --- | --- |
| `01_Setup` | Schema, volume, Spark version, and file path |
| `02_CSV_Parquet` | Snapshot, schemas, year layout, file counts, bytes, timings, equality assertions, formatted plans |
| `03_Bronze_Silver_Incremental` | Three date batches, replay, quarantine and reconciliation, Silver schema, Bronze and Silver history |
| `04_Delta_Operations` | APPEND, matched update and insert via MERGE, schema evolution, Time Travel, CHECK rejection, and history |
| `05_Gold_Analysis` | Gold KPIs, outcomes, violations, coverage, and numbered finding outputs E1–E3 |
| `06_Optimization` | Two before-and-after timing experiments with result parity and formatted plans |

## 3. Pipeline and measurement choices

- **Raw and Parquet.** Spark reads the 17 City columns with a positional, explicit string schema and a separate `_corrupt_record` field. The notebook validates the source header before reading. Strings preserve the input values for review. It derives a typed `parsed_date` and an integer `inspection_year`. Year 0 holds unparseable dates until Silver review. Notebook 02 writes Snappy and Gzip with the same year layout and writes a flat Snappy copy for the pruning comparison.
- **CSV versus Parquet.** Q1 counts inspections by year, Q2 counts outcomes in the selected year, and Q3 finds the 20 facility-and-risk groups with the most failures. The same query functions run against both inputs, and the notebook compares their ordered results. Table rows at this stage retain source-level duplicates and raw result labels.
- **Bronze and Silver.** Bronze retains each ingested record and its batch ID. The initial load covers dates before 2018-07-01, and the incrementals cover 2018-07-01 through 2021-12-31 and 2022-01-01 onward. Batch 1 also carries unparseable dates for review. Each write replaces only that Bronze batch; Silver merges the batch by inspection ID. Earliest valid date wins, with a hash of the raw row as the tie-breaker. `quality_review` retains invalid rows and duplicate losers, including source text and reason. Essential invalid values are quarantined. Missing or invalid optional coordinates, ZIPs and licenses become null, while missing facility and unclassified risk receive explicit categories. Optional missing violation text remains null.
- **Gold.** Decision rates use Pass, Fail, and Pass with Conditions as the denominator. Non-decision results appear in `gold_all_outcomes`. Marker patterns in the violation text produce distinct inspection/code pairs. Code prevalence contrasts use all decisions in their respective outcome groups and is interpreted as recorded prevalence. The City changed inspection procedures in July 2018, so violation code analysis is grouped by rule era.
- **Benchmarks.** A warm-up validates and fully collects results for each variant. Three timed Spark actions per variant alternate execution order. Median elapsed wall time includes Spark Connect and result transfer for small ordered outputs. Storage sums physical data bytes and shows data file counts, excluding directory markers and Spark metadata. Compare actual plans and report slower variants where observed.
- **Optimization.** Experiment A compares flat Snappy and year-partitioned Snappy for Q2. Look for a partition filter and, if available, query-profile files or bytes read. Experiment B compares a sort-merge baseline against a broadcast lookup. When the formatted plans do not confirm the intended join strategies, the notebook compares aggregation after versus before the lookup with the broadcast hint fixed. The small lookup has one label per Silver risk category.

## 4. Reruns and workspace compatibility

Run one notebook sequence at a time for a given project schema. Notebook 03 can resume against the same immutable CSV because the Bronze replacement and Silver merge can be replayed. The two tables commit separately, so rerun notebook 03 after an interrupted batch before using Gold. Notebook 03 tests a replay of batch 2 after processing all three and compares both table contents with their pre-replay versions. Gold and the review table are rebuilt on rerun. Notebook 04 recreates only its demonstration table and captures fresh versions each time.

Use a fresh project `SCHEMA` for a different export, a different subset, or changed batch boundaries. The manifest checks the upload name, timestamp, size, date and Spark source summary. Record the separate local SHA-256 if you need to verify that a local copy is the exact submitted snapshot. If the Free Edition quota interrupts a run, resume after the limit resets. For the same upload, rerun the interrupted notebook and then continue in order. If Spark reports a permission error, check the selected catalog and the schema/volume permissions.

The notebooks target Unity Catalog, Spark Connect-compatible DataFrame operations, and Delta SQL. They use the default Serverless environment with built-in libraries. The CSV is uploaded from Windows because Free Edition limits outbound domains. Data and generated Parquet stay in a volume, and Delta data stays in managed tables. The format and optimization comparisons require no manual cache or Spark configuration. Take screenshots through notebook outputs or Query Profile if available. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) · [Serverless limits](https://docs.databricks.com/aws/en/compute/serverless/limitations) · [Delta selective overwrite](https://docs.databricks.com/aws/en/delta/selective-overwrite) · [Delta constraints](https://docs.databricks.com/aws/en/tables/constraints) · [Delta history](https://docs.databricks.com/aws/en/tables/history) · [Spark SQL hints](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-qry-select-hints)

## 5. Verified Serverless results and submission

The December 10, 2026 Databricks Serverless run used Spark 4.2.0. Bronze and Silver each reconciled to 319,688 inspections, and the batch 2 replay preserved both table contents. Partitioned Snappy used 109.287 MiB versus 341.34 MiB for the CSV. The three CSV-to-Parquet query medians improved, while the isolated year-pruning experiment increased from 0.748 s to 2.041 s. The four-row broadcast lookup reduced the median from 0.579 s to 0.520 s. The [verified results](docs/VERIFIED_RESULTS.md) include benchmark values, Delta results and the three Gold findings.

The local [validation notes](docs/LOCAL_VALIDATION.md) document the earlier source and fixture checks. The editable report and PDF are submitted separately from Git. Keep raw data, generated tables, execution screenshots and reports outside the tracked tree. GitHub repository [nuerrr/Chicago-Food-Inspections-Lakehouse](https://github.com/nuerrr/Chicago-Food-Inspections-Lakehouse).

```powershell
git status --short
git ls-files
git remote -v
```
