# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Bronze and Silver by inspection date
# MAGIC Load the three batches in order, replay batch 2, and reconcile every source row.
# MAGIC Run one copy of this notebook at a time against the same schema.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

from pyspark.sql import Window

as_of = snapshot_date()
manifest_row = spark.table(table("source_manifest")).first()
source_file, = [entry for entry in dbutils.fs.ls(f"{ROOT}/raw") if entry.name == SOURCE_FILENAME]
assert (SOURCE_FILENAME, as_of, source_file.size, source_file.modificationTime) == (
    manifest_row.source_file, manifest_row.download_date,
    manifest_row.source_bytes, manifest_row.uploaded_mtime_ms,
), "Source manifest mismatch. Check 00_Config and the uploaded CSV."
staged = spark.read.parquet(PARQUET_PATHS["snappy_year"])
assert staged.count() == manifest_row.source_rows, "Rerun 02 to finish writing the Parquet snapshot."

BRONZE = table("bronze_inspections")
SILVER = table("silver_inspections")
REVIEW = table("quality_review")
batch_ids = (1, 2, 3)
first_cut, second_cut = BATCH_CUTS

# Unparseable dates travel with batch 1 so they can be quarantined.
dated = staged.withColumn(
    "batch_id",
    F.when(F.col("parsed_date").isNull() | (F.col("parsed_date") < F.lit(first_cut)), 1)
    .when(F.col("parsed_date") < F.lit(second_cut), 2)
    .otherwise(3),
)
bronze_source = dated.select(*CSV_COLUMNS, "_corrupt_record", "parsed_date", "inspection_year", "batch_id")
bronze_source.limit(0).write.format("delta").mode("ignore").saveAsTable(BRONZE)

# COMMAND ----------

def nonblank(name):
    value = F.trim(F.col(name))
    return F.when(value != "", value)


def prepare_inspections(frame):
    """Keep raw columns for review while deriving typed, normalized inspection fields."""
    raw_result = F.lower(F.regexp_replace(nonblank("results"), r"\s+", " "))
    result_map = {
        "pass": "Pass", "fail": "Fail",
        "pass w/ conditions": "Pass with Conditions",
        "pass with conditions": "Pass with Conditions",
        **OTHER_OUTCOMES,
    }
    map_entries = [F.lit(item) for pair in result_map.items() for item in pair]
    outcome = F.element_at(F.create_map(*map_entries), raw_result)
    risk_level = F.regexp_extract(
        F.lower(nonblank("risk")), r"^risk\s*([1-3])(?:\s|$|\()", 1
    )
    typed = (
        frame.withColumn("typed_id", F.expr("try_cast(trim(inspection_id) as bigint)"))
        .withColumn("license_number", F.expr("try_cast(trim(license) as bigint)"))
        .withColumn("latitude_num", F.expr("try_cast(trim(latitude) as double)"))
        .withColumn("longitude_num", F.expr("try_cast(trim(longitude) as double)"))
        .withColumn("inspection_outcome", outcome)
        .withColumn("risk_level", F.coalesce(F.when(risk_level != "", risk_level), F.lit("Unknown")))
        .withColumn("facility_group", F.coalesce(F.lower(nonblank("facility_type")), F.lit("unknown")))
        .withColumn("zip_code", F.when(nonblank("zip").rlike(r"^\d{5}$"), nonblank("zip")))
        .withColumn(
            "source_hash",
            F.sha2(F.to_json(F.struct(*(F.col(name) for name in CSV_COLUMNS))), 256),
        )
    )
    return typed.withColumn(
        "invalid_reason",
        F.concat_ws(
            "; ",
            F.when(F.col("_corrupt_record").isNotNull(), "CSV parse error"),
            F.when(F.col("typed_id").isNull() | (F.col("typed_id") <= 0), "invalid inspection ID"),
            F.when(
                F.col("parsed_date").isNull()
                | ~F.col("parsed_date").between(F.lit(FIRST_VALID_DATE), F.lit(as_of)),
                "missing, malformed, or out-of-range inspection date",
            ),
            F.when(F.col("inspection_outcome").isNull(), "missing or unrecognized outcome"),
        ),
    )


def valid_candidates(prepared):
    return prepared.where(F.col("invalid_reason") == "")


def with_duplicate_rank(valid):
    # Earliest valid date wins; the raw-row hash breaks same-day conflicts consistently.
    key_order = Window.partitionBy("typed_id").orderBy("parsed_date", "source_hash")
    return valid.withColumn("duplicate_rank", F.row_number().over(key_order))


def silver_fields(valid):
    return valid.select(
        F.col("typed_id").alias("inspection_id"),
        nonblank("dba_name").alias("dba_name"),
        F.when(F.col("license_number") > 0, F.col("license_number")).alias("license_number"),
        F.col("parsed_date").alias("inspection_date"),
        F.to_date(F.date_trunc("month", "parsed_date")).alias("inspection_month"),
        "inspection_year", "facility_group", "risk_level", "zip_code",
        F.upper(nonblank("city")).alias("city"),
        F.upper(nonblank("state")).alias("state"),
        nonblank("inspection_type").alias("inspection_type"),
        F.col("inspection_outcome").alias("outcome"),
        F.col("inspection_outcome").isin(*DECISION_OUTCOMES).alias("is_decision"),
        nonblank("violations").alias("violations_text"),
        F.when(F.col("latitude_num").between(-90, 90), F.col("latitude_num")).alias("latitude"),
        F.when(F.col("longitude_num").between(-180, 180), F.col("longitude_num")).alias("longitude"),
        "batch_id", "source_hash",
    )


silver_fields(prepare_inspections(bronze_source)).limit(0).write.format("delta").mode("ignore").saveAsTable(SILVER)

# COMMAND ----------

# The real export can have zero hard rejects. Exercise the rules on in-memory rows only.
fixture = spark.createDataFrame(
    [
        ("101", "01/05/2018", " Pass w/ Conditions ", "999", None),
        ("101", "01/05/2023", "Fail", None, None),
        ("bad", "02/01/2023", "Pass", None, None),
        ("102", "02/30/2023", "Pass", None, None),
        ("103", "01/07/2023", "Unrecognized", None, None),
        ("104", "01/07/2023", "Pass", None, "demo corrupt CSV payload"),
    ],
    "inspection_id string, inspection_date string, results string, latitude string, _corrupt_record string",
)
fixture_raw = fixture.select(
    *(F.col(name) if name in fixture.columns else F.lit(None).cast("string").alias(name)
      for name in (*CSV_COLUMNS, "_corrupt_record"))
)
fixture_prepared = prepare_inspections(with_parsed_date(fixture_raw).withColumn("batch_id", F.lit(0)))
expected_reasons = {"invalid inspection ID", "missing, malformed, or out-of-range inspection date",
                    "missing or unrecognized outcome", "CSV parse error"}
fixture_rejected = fixture_prepared.where(F.col("invalid_reason") != "").select("inspection_id", "invalid_reason")
fixture_reasons = [row.invalid_reason for row in fixture_rejected.collect()]
assert len(fixture_reasons) == len(expected_reasons) and set(fixture_reasons) == expected_reasons
fixture_ranked = with_duplicate_rank(valid_candidates(fixture_prepared))
fixture_winner, = silver_fields(fixture_ranked.where("duplicate_rank = 1")).collect()
assert fixture_ranked.where("duplicate_rank > 1").count() == 1
assert (fixture_winner.outcome, fixture_winner.inspection_year) == ("Pass with Conditions", 2018)
assert fixture_winner.latitude is None and fixture_winner.facility_group == "unknown"
print("PASS: in-memory fixture exercised rejection, deduplication, normalization, and missing values.")
display(fixture_rejected.orderBy("inspection_id"))

# COMMAND ----------

def run_batch(batch_id):
    incoming = bronze_source.where(F.col("batch_id") == batch_id)
    incoming_count = incoming.count()
    assert incoming_count > 0, f"Batch {batch_id} is empty. Check your source and batch cuts."
    incoming.createOrReplaceTempView("incoming_bronze")
    spark.sql(f"""
        INSERT INTO {BRONZE} REPLACE WHERE batch_id = {batch_id}
        SELECT * FROM incoming_bronze
    """).collect()

    # Silver consumes the persisted Bronze slice, so each merge processes only this batch.
    persisted = spark.table(BRONZE).where(F.col("batch_id") == batch_id)
    prepared = prepare_inspections(persisted)
    valid = valid_candidates(prepared)
    winners = with_duplicate_rank(valid).where(F.col("duplicate_rank") == 1)
    silver_fields(winners).createOrReplaceTempView("incoming_silver")
    merge_metrics = spark.sql(f"""
        MERGE INTO {SILVER} AS target
        USING incoming_silver AS source
        ON target.inspection_id = source.inspection_id
        WHEN MATCHED AND (
            source.inspection_date < target.inspection_date OR
            (source.inspection_date = target.inspection_date AND source.source_hash < target.source_hash)
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    valid_count = valid.count()
    print(f"Batch {batch_id} Silver MERGE metrics:", merge_metrics)
    return (
        batch_id, incoming_count, incoming_count - valid_count,
        valid_count - winners.count(), spark.table(SILVER).count(),
    )


batch_summary = [run_batch(batch_id) for batch_id in batch_ids]
summary_schema = (
    "batch_id int, bronze_rows long, invalid_rows long, in_batch_duplicate_rows long, silver_rows_after long"
)
display(spark.createDataFrame(batch_summary, summary_schema).orderBy("batch_id"))

# COMMAND ----------

def latest_version(name):
    return spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version


def read_version(name, version):
    return spark.sql(f"SELECT * FROM {name} VERSION AS OF {int(version)}")


def replay_batch(batch_id):
    bronze_before = latest_version(BRONZE)
    silver_before = latest_version(SILVER)
    replay_summary = run_batch(batch_id)
    assert_same_rows(read_version(BRONZE, bronze_before), spark.table(BRONZE), "Bronze replay")
    assert_same_rows(read_version(SILVER, silver_before), spark.table(SILVER), "Silver replay")
    print(f"PASS: batch {batch_id} replay kept both row multisets identical.")
    print("Bronze versions before/after:", bronze_before, latest_version(BRONZE))
    print("Silver versions before/after:", silver_before, latest_version(SILVER))
    return replay_summary


display(spark.createDataFrame([replay_batch(2)], summary_schema))

# COMMAND ----------

# Build an audit of every rejected Bronze row, including cross-batch duplicates.
prepared_all = prepare_inspections(spark.table(BRONZE))
ranked_all = with_duplicate_rank(valid_candidates(prepared_all))
invalid = prepared_all.where(F.col("invalid_reason") != "").withColumn(
    "review_reason", F.col("invalid_reason")
)
duplicates = ranked_all.where(F.col("duplicate_rank") > 1).withColumn(
    "review_reason", F.lit("duplicate inspection ID")
)
review_columns = (*CSV_COLUMNS, "_corrupt_record", "batch_id", "parsed_date", "source_hash", "review_reason")
review = invalid.select(*review_columns).unionByName(duplicates.select(*review_columns))
review.write.format("delta").mode("overwrite").saveAsTable(REVIEW)

bronze_count = spark.table(BRONZE).count()
silver = spark.table(SILVER)
silver_count = silver.count()
review_count = spark.table(REVIEW).count()
assert bronze_count == manifest_row.source_rows == silver_count + review_count, "Row reconciliation failed"
assert not silver.groupBy("inspection_id").count().where("count > 1").limit(1).collect()
expected_silver = silver_fields(ranked_all.where("duplicate_rank = 1"))
assert_same_rows(expected_silver, silver, "Incremental Silver vs global winners")

display(spark.createDataFrame(
    [(bronze_count, silver_count, review_count)],
    "bronze_rows long, silver_rows long, rejected_or_duplicate_rows long",
))
display(spark.table(REVIEW).groupBy("batch_id", "review_reason").count().orderBy("batch_id", F.desc("count")))
display(spark.table(REVIEW).select(
    "inspection_id", "inspection_date", "results", "batch_id", "review_reason"
).orderBy("batch_id", "review_reason", "inspection_id").limit(20))
display(silver.agg(
    F.count_if(F.col("license_number").isNull()).alias("missing_license"),
    F.count_if(F.col("risk_level") == "Unknown").alias("unknown_risk"),
    F.count_if(F.col("facility_group") == "unknown").alias("unknown_facility"),
    F.count_if(F.col("zip_code").isNull()).alias("missing_zip"),
    F.count_if(F.col("violations_text").isNull()).alias("missing_violation_text"),
))
print("Silver schema")
silver.printSchema()
for name in (BRONZE, SILVER):
    display(spark.sql(f"DESCRIBE HISTORY {name} LIMIT 10").select(
        "version", "timestamp", "operation", "operationParameters", "operationMetrics"
    ))
