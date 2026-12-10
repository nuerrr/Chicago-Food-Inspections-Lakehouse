# Screenshot and evidence checklist

Use your actual Databricks run. Give each image or exported output a short caption with its notebook number, query or experiment, and run date. Capture readable tables or paste text where a full plan cannot fit in one screenshot. Keep the source CSV and generated data outside Git.

- [ ] **01 · Environment.** Serverless selector, Spark version, project schema/volume, and actual uploaded file path.
- [ ] **02 · Snapshot and schema.** Upload manifest with CSV bytes, row count, selected date range and download date. Explicit Raw schema and the derived Parquet schema.
- [ ] **02 · Parquet files.** Year directory listing in Catalog Explorer or partition counts. Capture both Snappy and Gzip bytes, MiB and file counts. Include the flat Snappy baseline.
- [ ] **02 · Query benchmark.** Q1, Q2 and Q3 ordered result outputs with all timed trials and medians for both formats. Capture the formatted plans for the CSV and Parquet versions. Capture the Snappy versus Gzip trials for Q2.
- [ ] **03 · Batch processing.** Three batch summaries in order, including the merge metrics, date windows and growing Silver totals on a fresh run.
- [ ] **03 · Replay and validation.** Batch 2 replay and before/after table versions, the row-equivalence PASS, final row reconciliation and uniqueness. Capture any review rows, the optional field summary, and the clearly labeled synthetic fixture output.
- [ ] **03 · Schemas and histories.** Silver schema and Bronze/Silver history with operations, parameters and metrics.
- [ ] **04 · Delta demo.** APPEND output, MERGE matched-update and insert output, schema before/after, historical versus current output, named CHECK error and no-commit assertion. Include the table history. Expand the map fields if needed.
- [ ] **05 · Gold KPIs.** KPI table, outcome counts, monthly outcomes, risk and facility summaries. For a chart, select **+ → Visualization** on the monthly output, choose a line chart, use `inspection_month` for x and `fail_pct` for y, then name the chart with its decision denominator.
- [ ] **05 · Violations and findings.** Parsing coverage, top codes by era, and E1–E3 outputs. Capture the numerators and denominators used in the report alongside rates.
- [ ] **06 · Optimization A.** Flat and year-partitioned before-and-after plans, result parity and time trials. Include query-profile files or bytes scanned if shown.
- [ ] **06 · Optimization B.** Record the branch used, both formatted query plans, equality result and timing trials. For a broadcast run show the join/exchange operators; for pre-aggregation show aggregation placement.
- [ ] **Submission.** Complete the report, identify the Git commit, and verify tracked files with `git ls-files`. Remove secrets or account identifiers from evidence intended for submission.

To inspect a missing metrics panel, open the notebook command's performance details or follow its **Query Profile** link, if available. The notebook's formatted plans and timing tables are the required comparison evidence even when extra profile metrics are unavailable. [Databricks Query Profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)
