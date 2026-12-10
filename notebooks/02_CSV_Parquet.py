# Databricks notebook source
# MAGIC %md
# MAGIC # 02. Snapshot, Parquet conversion, and format benchmark
# MAGIC Run after uploading the CSV and setting DOWNLOAD_DATE in 00_Config.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

downloaded = snapshot_date()
check_csv_header()
source_file, = [entry for entry in dbutils.fs.ls(f"{ROOT}/raw") if entry.name == SOURCE_FILENAME]
raw = read_csv()
raw.printSchema()
source_summary = raw.agg(
    F.count("*").alias("source_rows"),
    F.min("parsed_date").alias("first_parsed_date"),
    F.max("parsed_date").alias("last_parsed_date"),
    F.count_if(F.col("parsed_date").isNull()).alias("unparsed_dates"),
).first()
assert source_summary.source_rows > 0, "The uploaded source CSV is empty."
assert raw.where(F.col("inspection_year") == BENCHMARK_YEAR).limit(1).collect(), (
    "Set BENCHMARK_YEAR in 00_Config to a year present in the CSV."
)

# Pin this schema to one immutable uploaded snapshot. Use a fresh schema for a new CSV.
manifest = spark.createDataFrame(
    [(SOURCE_FILENAME, downloaded, source_file.size, source_file.modificationTime, *source_summary)],
    "source_file string, download_date date, source_bytes long, uploaded_mtime_ms long, "
    "source_rows long, first_parsed_date date, last_parsed_date date, unparsed_dates long",
)
manifest.write.format("delta").mode("ignore").saveAsTable(table("source_manifest"))
assert spark.table(table("source_manifest")).collect() == manifest.collect(), (
    "Snapshot differs from the existing project manifest. Use a fresh project SCHEMA."
)
display(spark.table(table("source_manifest")))

# COMMAND ----------

# All variants use the same parsed rows. Only the layout or codec changes.
layouts = [
    ("snappy_year", "snappy", True),
    ("gzip_year", "gzip", True),
    ("snappy_flat", "snappy", False),
]
for name, compression, partitioned in layouts:
    writer = raw.write.mode("overwrite").option("compression", compression)
    if partitioned:
        writer = writer.partitionBy("inspection_year")
    writer.parquet(PARQUET_PATHS[name])

partitioned_parquet = spark.read.parquet(PARQUET_PATHS["snappy_year"])
partitioned_parquet.printSchema()
display(partitioned_parquet.groupBy("inspection_year").count().orderBy("inspection_year"))

storage = [("CSV", 1, source_file.size)]
for name, _, _ in layouts:
    files, size = file_totals(PARQUET_PATHS[name], ".parquet")
    assert files > 0 and size > 0, name
    variant = spark.read.parquet(PARQUET_PATHS[name]).select(*raw.columns)
    assert_same_rows(raw, variant, f"CSV vs {name} conversion")
    storage.append((name, files, size))

display(spark.createDataFrame(storage, "variant string, data_files long, bytes long").select(
    "*",
    F.round(F.col("bytes") / (1024 ** 2), 3).alias("MiB"),
    F.round(F.col("bytes") / F.lit(source_file.size), 4).alias("fraction_of_csv"),
))

# COMMAND ----------

for number in (1, 2, 3):
    print(f"CSV plan, Q{number}")
    raw_query(read_csv(), number).explain("formatted")
    print(f"Snappy Parquet plan, Q{number}")
    raw_query(spark.read.parquet(PARQUET_PATHS["snappy_year"]), number).explain("formatted")
    rows = measure_pair(
        f"Format Q{number}",
        "CSV", lambda: raw_query(read_csv(), number),
        "Parquet Snappy", lambda: raw_query(spark.read.parquet(PARQUET_PATHS["snappy_year"]), number),
    )
    print("Equivalent ordered results:", rows)

# COMMAND ----------

# Same year partitioning on both sides, with the same workload as Q2.
measure_pair(
    "Codec Q2",
    "Snappy", lambda: raw_query(spark.read.parquet(PARQUET_PATHS["snappy_year"]), 2),
    "Gzip", lambda: raw_query(spark.read.parquet(PARQUET_PATHS["gzip_year"]), 2),
)
