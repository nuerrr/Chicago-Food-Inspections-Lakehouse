# Databricks notebook source
# MAGIC %md
# MAGIC # 04. Delta operations on an isolated demonstration table
# MAGIC This notebook uses actual IDs from Silver and deliberately edits only the demo table.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

DEMO = table("demo_delta_operations")
sample = spark.table(table("silver_inspections")).select("inspection_id", "outcome")
sample_ids = [row.inspection_id for row in sample.orderBy("inspection_id").limit(3).collect()]
assert len(sample_ids) == 3, "Run 03 and check that Silver has at least three rows."
first_id, second_id, third_id = sample_ids


def version():
    return spark.sql(f"DESCRIBE HISTORY {DEMO} LIMIT 1").first().version


def show_demo():
    display(spark.table(DEMO).orderBy("inspection_id"))


spark.sql(f"""
    CREATE OR REPLACE TABLE {DEMO} (
        inspection_id BIGINT NOT NULL,
        outcome STRING NOT NULL
    ) USING DELTA
""").collect()
spark.sql(f"ALTER TABLE {DEMO} ADD CONSTRAINT positive_inspection_id CHECK (inspection_id > 0)").collect()

sample.where(F.col("inspection_id") == first_id).write.format("delta").mode("append").saveAsTable(DEMO)
initial_version = version()
sample.where(F.col("inspection_id") == second_id).write.format("delta").mode("append").saveAsTable(DEMO)
assert spark.table(DEMO).count() == 2
print("Two one-row appends; initial data version:", initial_version, "current version:", version())
show_demo()

# COMMAND ----------

# Demonstrate a matched update and a new insert using a demo-only outcome.
merge_source = (
    sample.where(F.col("inspection_id").isin(first_id, third_id))
    .withColumn("outcome", F.when(F.col("inspection_id") == first_id, F.lit("Demo correction"))
                .otherwise(F.col("outcome")))
)
merge_source.createOrReplaceTempView("demo_updates")
display(spark.sql(f"""
    MERGE INTO {DEMO} AS target
    USING demo_updates AS source
    ON target.inspection_id = source.inspection_id
    WHEN MATCHED THEN UPDATE SET outcome = source.outcome
    WHEN NOT MATCHED THEN INSERT (inspection_id, outcome) VALUES (source.inspection_id, source.outcome)
"""))
after_merge = spark.table(DEMO).orderBy("inspection_id").collect()
assert len(after_merge) == 3
assert {row.inspection_id: row.outcome for row in after_merge}[first_id] == "Demo correction"
show_demo()

# COMMAND ----------

# Per-write schema evolution adds source_note and preserves existing rows.
spark.table(DEMO).printSchema()
new_id = max(sample_ids) + 1  # Distinct in the demo table.
new_row = spark.createDataFrame(
    [(new_id, "Demo schema evolution", "New column added with mergeSchema")],
    "inspection_id long, outcome string, source_note string",
)
new_row.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(DEMO)
assert spark.table(DEMO).where(F.col("source_note").isNull()).count() == 3
assert spark.table(DEMO).where(F.col("source_note").isNotNull()).count() == 1
spark.table(DEMO).printSchema()
show_demo()

# COMMAND ----------

old_snapshot = spark.sql(f"SELECT * FROM {DEMO} VERSION AS OF {int(initial_version)}")
old_rows = old_snapshot.collect()
original_outcome = sample.where(F.col("inspection_id") == first_id).first().outcome
assert len(old_rows) == 1 and old_rows[0].inspection_id == first_id
assert old_rows[0].outcome == original_outcome and "source_note" not in old_snapshot.columns
print("Time Travel version:", initial_version, "Current version:", version())
display(old_snapshot)
show_demo()

# COMMAND ----------

def expect_check_rejection():
    before = version()
    try:
        spark.sql(f"INSERT INTO {DEMO} VALUES (-1, 'Demo invalid row', NULL)").collect()
    except Exception as error:
        message = str(error)
        # Verify the error is the intended CHECK constraint, not an unrelated failure.
        if "positive_inspection_id" not in message.lower():
            raise
        print("Expected CHECK constraint error:", message.splitlines()[0])
    else:
        raise AssertionError("The invalid ID was accepted.")
    assert version() == before and spark.table(DEMO).count() == 4
    print("PASS: the rejected insert made no Delta commit and row count stayed at 4.")


expect_check_rejection()
display(spark.sql(f"SHOW TBLPROPERTIES {DEMO}"))
display(spark.sql(f"DESCRIBE HISTORY {DEMO} LIMIT 12").select(
    "version", "timestamp", "operation", "operationParameters", "operationMetrics"
))
