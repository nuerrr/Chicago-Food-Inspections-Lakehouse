# Verified Databricks execution

Run on December 10, 2026 using Databricks Free Edition Serverless (Spark 4.2.0). The full City of Chicago export contained 319,688 records, with inspection dates from 2010-01-04 to 2026-12-09 and no unparsed dates. The download date was 2026-12-10.

## Formats and compression

| Layout | Files | Bytes | MiB |
| --- | ---: | ---: | ---: |
| CSV | 1 | 357,921,318 | 341.34 |
| Snappy by year | 17 | 114,595,377 | 109.287 |
| Gzip by year | 17 | 66,900,951 | 63.802 |
| Flat Snappy | 1 | 101,634,777 | 96.926 |

| Comparison | Before median (s) | After median (s) | Output rows |
| --- | ---: | ---: | ---: |
| Q1 annual counts, CSV vs Snappy | 4.288 | 2.439 | 17 |
| Q2 2023 outcomes, CSV vs Snappy | 4.263 | 2.423 | 7 |
| Q3 top 20 facility/risk groups by failures, CSV vs Snappy | 4.284 | 2.472 | 20 |
| Q2 Snappy vs Gzip, both year partitioned | 2.133 | 2.117 | 7 |
| Pruning experiment, flat vs year-partitioned Snappy | 0.748 | 2.041 | 7 |
| Sort-merge hint vs broadcast hint | 0.579 | 0.520 | 27 |

Timings are medians of three collected trials per variant, after a warm-up. Partitioned Snappy took 2.73 times as long as flat Snappy in the isolated pruning comparison. The flat plan showed dictionary and required-data filters on `inspection_year = 2023`. File and partition discovery overhead, the different physical layouts, and warm reads are possible explanations for the measured slowdown. Actual files and bytes scanned were unavailable in the supplied evidence.

The sort-merge baseline showed `SortMergeJoin Inner`, a Photon sort and shuffle stages. The broadcast experiment returned the same 27 rows with a median about 10.2% lower. Its four-row lookup was an appropriate build side.

## Pipeline and Delta

- Batch sizes were 172,879, 57,839, and 88,970. The Silver totals after the writes were 172,879, 230,718, and 319,688.
- Batch 2 replay kept both row multisets identical and affected zero Silver rows. Bronze and Silver versions advanced from 3 to 4.
- The source reconciliation recorded 319,688 rows in Bronze and Silver and zero invalid or duplicate review rows. An isolated in-memory fixture exercised invalid IDs, malformed dates, unknown outcomes, parse errors, deduplication, normalization and missing values.
- Demo history showed APPEND at versions 2 and 3, MERGE at 4 (one update and one insert), and an evolving append at 5. Time Travel read version 2. The positive-ID CHECK rejected a negative ID without committing or changing the four-row demo total.

## Gold findings

There were 274,346 decision inspections. The 165,527 passes, 61,535 failures and 47,284 conditional passes correspond to 60.34%, 22.43% and 17.24%. Gold counted 49,467 distinct positive license numbers and 229,283 inspections with violation text. All rows with text yielded at least one parsed code.

1. Among eligible months in the newer rule era, August 2023 had 414 failures in 1,492 decisions (27.75%). December 2024 had 216 in 1,293 (16.71%). The gap was 11.04 percentage points.
2. Newer-era Risk 3 had 1,631 failures in 6,372 decisions (25.60%), versus 22,232 in 98,298 (22.62%) for Risk 1 and 4,137 in 18,452 (22.42%) for Risk 2.
3. Newer-era code 38 was recorded in 13,235 of 28,001 failures (47.27%) and 7,446 of 95,125 other decisions (7.83%), a gap of 39.44 points. Each inspection/code pair counted once.

See the separately submitted report for figures and the evidence cross-check. The repository contains aggregate results and reproducible source code. Source data, screenshots, student identification, and reports are stored outside the tracked Git tree.

The extra formatted plan capture confirmed PhotonBroadcastHashJoin Inner after the broadcast hint. The year-partitioned capture showed the Photon Parquet scan node, but stopped before the partition-filter details.
