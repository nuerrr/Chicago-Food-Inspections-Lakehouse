# Databricks notebook source
# MAGIC %md
# MAGIC # Project configuration and shared Spark functions
# MAGIC Edit the values in the next cell once. The numbered notebooks load this notebook.

# COMMAND ----------

from datetime import date
from statistics import median
from time import perf_counter
import csv
import re

from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = ""  # Blank uses the current Unity Catalog catalog. Set explicitly if needed.
SCHEMA = "chicago_food_lakehouse"
VOLUME = "lakehouse_files"
DOWNLOAD_DATE = "2026-12-10"  # UTC download date of the inspected export.csv. Update for a new export.
SOURCE_FILENAME = "export.csv"
BENCHMARK_YEAR = 2023  # Choose a year present in your selected data.
TIMED_REPEATS = 3
BATCH_CUTS = (date(2018, 7, 1), date(2022, 1, 1))
FIRST_VALID_DATE = date(2010, 1, 1)

catalog = CATALOG or spark.sql("SELECT current_catalog()").first()[0]
for identifier in (catalog, SCHEMA, VOLUME):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", identifier):
        raise ValueError(f"Unsupported identifier: {identifier!r}")
if catalog.lower() in {"hive_metastore", "spark_catalog", "system"}:
    raise ValueError("Set CATALOG to a writable Unity Catalog catalog in 00_Config.")
if not re.fullmatch(r"[A-Za-z0-9_-]+\.csv", SOURCE_FILENAME):
    raise ValueError("SOURCE_FILENAME must be a simple .csv file name.")
if TIMED_REPEATS < 1 or not 2010 <= BENCHMARK_YEAR <= 9999:
    raise ValueError("Check TIMED_REPEATS and BENCHMARK_YEAR.")

NAMESPACE = f"`{catalog}`.`{SCHEMA}`"
ROOT = f"/Volumes/{catalog}/{SCHEMA}/{VOLUME}"
RAW_PATH = f"{ROOT}/raw/{SOURCE_FILENAME}"
PARQUET_PATHS = {
    "snappy_year": f"{ROOT}/parquet/snappy_year",
    "gzip_year": f"{ROOT}/parquet/gzip_year",
    "snappy_flat": f"{ROOT}/parquet/snappy_flat",
}

# The landing schema uses strings so invalid IDs, dates, and coordinates survive
# long enough to be audited. CSV field order is the order in the city export.
CSV_COLUMNS = (
    "inspection_id", "dba_name", "aka_name", "license", "facility_type", "risk",
    "address", "city", "state", "zip", "inspection_date", "inspection_type",
    "results", "violations", "latitude", "longitude", "location",
)
CSV_SCHEMA = T.StructType(
    [T.StructField(name, T.StringType(), True) for name in CSV_COLUMNS]
    + [T.StructField("_corrupt_record", T.StringType(), True)]
)
DECISION_OUTCOMES = ("Pass", "Fail", "Pass with Conditions")
OTHER_OUTCOMES = {
    "no entry": "No Entry",
    "out of business": "Out of Business",
    "not ready": "Not Ready",
    "business not located": "Business Not Located",
}

# COMMAND ----------

def table(name):
    return f"{NAMESPACE}.`{name}`"


def snapshot_date():
    try:
        parsed_date = date.fromisoformat(DOWNLOAD_DATE)
    except ValueError as error:
        raise ValueError("Set DOWNLOAD_DATE in 00_Config to the actual download date.") from error
    if parsed_date.isoformat() != DOWNLOAD_DATE or parsed_date < BATCH_CUTS[-1]:
        raise ValueError("Use a YYYY-MM-DD snapshot date on or after the last batch cut.")
    return parsed_date


def normalized_header(value):
    return re.sub(r"[^a-z0-9]", "", value.lstrip("\ufeff").lower())


def check_csv_header():
    first_line = dbutils.fs.head(RAW_PATH, 4096).splitlines()[0]
    header = next(csv.reader([first_line]))
    if list(map(normalized_header, header)) != list(map(normalized_header, CSV_COLUMNS)):
        raise ValueError(f"Unexpected Chicago CSV header or field order: {header}")
    print("Verified CSV header:", header)


def with_parsed_date(frame):
    text = F.trim(F.col("inspection_date"))
    iso_pattern = r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?$"
    iso_date = F.when(text.rlike(iso_pattern), F.substring(text, 1, 10))
    # SQL try_cast and try_to_timestamp safely return null under ANSI mode.
    return (
        frame.withColumn("_iso_date", iso_date)
        .withColumn(
            "parsed_date",
            F.coalesce(
                F.expr("try_cast(_iso_date AS DATE)"),
                F.when(
                    text.rlike(r"^\d{1,2}/\d{1,2}/\d{4}$"),
                    F.expr("cast(try_to_timestamp(trim(inspection_date), 'M/d/yyyy') as date)"),
                ),
            ),
        )
        .drop("_iso_date")
        .withColumn("inspection_year", F.coalesce(F.year("parsed_date"), F.lit(0)))
    )


def read_csv():
    return with_parsed_date(
        spark.read.schema(CSV_SCHEMA)
        .options(
            header=True, multiLine=True, mode="PERMISSIVE", escape='"',
            columnNameOfCorruptRecord="_corrupt_record",
        )
        .csv(RAW_PATH)
    )


def raw_query(frame, query_number):
    if query_number == 1:
        return frame.groupBy("inspection_year").count().orderBy("inspection_year")
    if query_number == 2:
        return (
            frame.where(F.col("inspection_year") == BENCHMARK_YEAR)
            .groupBy(F.lower(F.trim("results")).alias("outcome"))
            .count().orderBy("outcome")
        )
    if query_number == 3:
        return (
            frame.where(F.lower(F.trim("results")) == "fail")
            .groupBy(
                F.lower(F.trim("facility_type")).alias("facility"),
                F.lower(F.trim("risk")).alias("risk"),
            )
            .count().orderBy(F.desc("count"), "facility", "risk").limit(20)
        )
    raise ValueError(f"Unknown query: {query_number}")


def measure_pair(label, before_name, before, after_name, after):
    # One untimed warm-up per variant also validates the fully collected result.
    before_rows = before().collect()
    after_rows = after().collect()
    assert before_rows == after_rows and before_rows, f"{label}: output mismatch or empty result"
    builders = [(before_name, before), (after_name, after)]
    timings = {before_name: [], after_name: []}
    for repeat in range(TIMED_REPEATS):
        order = builders if repeat % 2 == 0 else builders[::-1]
        for name, build in order:
            query = build()
            start = perf_counter()
            actual_rows = query.collect()
            duration = perf_counter() - start
            assert actual_rows == before_rows, f"{label}: inconsistent result for {name}"
            timings[name].append(duration)

    before_median = median(timings[before_name])
    after_median = median(timings[after_name])
    display(spark.createDataFrame(
        [(label, name, values, median(values), len(before_rows)) for name, values in timings.items()],
        "experiment string, variant string, trials_seconds array<double>, median_seconds double, result_rows long",
    ))
    print(f"PASS: all {label} results matched ({len(before_rows)} ordered rows).")
    print(f"{label}: before/after median ratio = {before_median / after_median:.3f}x")
    return before_rows


def file_totals(path, extension):
    files = 0
    size = 0
    for entry in dbutils.fs.ls(path):
        if entry.path.endswith("/"):
            child_files, child_size = file_totals(entry.path, extension)
            files += child_files
            size += child_size
        elif entry.name.endswith(extension):
            files += 1
            size += entry.size
    return files, size


def assert_same_rows(left, right, label):
    # Both differences are needed because a one-way difference can miss row additions.
    assert left.columns == right.columns, f"{label}: column order changed"
    assert not left.exceptAll(right).limit(1).collect(), f"{label}: rows removed or changed"
    assert not right.exceptAll(left).limit(1).collect(), f"{label}: rows added or changed"
