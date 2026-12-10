# Databricks notebook source
# MAGIC %md
# MAGIC # 06. Two optimization experiments
# MAGIC Run on the same Serverless compute as the earlier benchmarks. Capture both plans and all timed trials.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

# Experiment A uses identical logical rows and Snappy on both sides.
# The flat file scan can still use Parquet statistics; inspect actual pruning in the plans/profile.
def year_outcomes(layout):
    return raw_query(spark.read.parquet(PARQUET_PATHS[layout]), 2)


print("A before: flat Snappy Parquet")
year_outcomes("snappy_flat").explain("formatted")
print("A after: year-partitioned Snappy Parquet")
year_outcomes("snappy_year").explain("formatted")
display(spark.read.parquet(PARQUET_PATHS["snappy_year"])
        .groupBy("inspection_year").count().orderBy("inspection_year"))
measure_pair(
    "A. Year partition pruning",
    "Flat Snappy", lambda: year_outcomes("snappy_flat"),
    "Year partitioned Snappy", lambda: year_outcomes("snappy_year"),
)

# COMMAND ----------

silver_table = table("silver_inspections")
lookup_sql = """
    SELECT * FROM VALUES ('1', 'High'), ('2', 'Medium'), ('3', 'Low'), ('Unknown', 'Unknown')
    AS risk_lookup(risk_level, risk_label)
"""
spark.sql(lookup_sql).createOrReplaceTempView("inspection_risk_lookup")


def risk_join_sql(hint):
    return f"""
        SELECT /*+ {hint} */ lookup.risk_label, inspections.outcome, COUNT(*) AS inspections
        FROM {silver_table} AS inspections
        INNER JOIN inspection_risk_lookup AS lookup
          ON inspections.risk_level = lookup.risk_level
        GROUP BY lookup.risk_label, inspections.outcome
        ORDER BY lookup.risk_label, inspections.outcome
    """


before_sql = risk_join_sql("MERGE(inspections, lookup)")
broadcast_sql = risk_join_sql("BROADCAST(lookup)")
print("B before: sort-merge hint")
spark.sql(before_sql).explain("formatted")
print("B after: broadcast the four-row risk lookup")
spark.sql(broadcast_sql).explain("formatted")

before_plan = spark.sql(f"EXPLAIN FORMATTED {before_sql}").first()[0].lower()
broadcast_plan = spark.sql(f"EXPLAIN FORMATTED {broadcast_sql}").first()[0].lower()
if "sortmergejoin" in before_plan and "broadcast" in broadcast_plan:
    measure_pair(
        "B. Broadcast join",
        "Sort-merge hint", lambda: spark.sql(before_sql),
        "Broadcast hint", lambda: spark.sql(broadcast_sql),
    )
else:
    # If the engine converges on the same join strategy, use an explicit reduction
    # before the join. Keep the lookup and broadcast hint fixed for this comparison.
    preaggregate_sql = f"""
        WITH inspection_counts AS (
            SELECT risk_level, outcome, COUNT(*) AS inspections
            FROM {silver_table}
            GROUP BY risk_level, outcome
        )
        SELECT /*+ BROADCAST(lookup) */ lookup.risk_label, counts.outcome, counts.inspections
        FROM inspection_counts AS counts
        INNER JOIN inspection_risk_lookup AS lookup ON counts.risk_level = lookup.risk_level
        ORDER BY lookup.risk_label, counts.outcome
    """
    print("The formatted plans did not confirm the expected join strategies.")
    print("B fallback before: broadcast the lookup and aggregate after joining")
    spark.sql(broadcast_sql).explain("formatted")
    print("B fallback after: group inspections by risk and outcome before joining")
    spark.sql(preaggregate_sql).explain("formatted")
    measure_pair(
        "B. Pre-aggregate before join",
        "Join then aggregate", lambda: spark.sql(broadcast_sql),
        "Aggregate then join", lambda: spark.sql(preaggregate_sql),
    )
