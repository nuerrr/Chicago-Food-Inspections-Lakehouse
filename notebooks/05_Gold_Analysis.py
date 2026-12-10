# Databricks notebook source
# MAGIC %md
# MAGIC # 05. Gold KPIs, outcome analysis, and violations
# MAGIC The City changed inspection procedures on 2018-07-01. Keep the two rule eras separate in the violation analysis.

# COMMAND ----------

# MAGIC %run ./00_Config

# COMMAND ----------

def count_where(condition, name):
    return F.count_if(condition).alias(name)


def percent(numerator, denominator):
    return F.round(F.try_divide(F.lit(100.0) * F.col(numerator), F.col(denominator)), 2)


def outcomes(frame, *groups):
    return frame.groupBy(*groups).agg(
        F.count("*").alias("total_inspections"),
        count_where(F.col("is_decision"), "decision_inspections"),
        count_where(F.col("outcome") == "Pass", "pass_count"),
        count_where(F.col("outcome") == "Fail", "fail_count"),
        count_where(F.col("outcome") == "Pass with Conditions", "conditional_pass_count"),
        count_where(F.col("violations_text").isNotNull(), "reported_violation_text_count"),
        F.countDistinct("license_number").alias("distinct_license_numbers"),
    ).select(
        "*",
        percent("pass_count", "decision_inspections").alias("pass_pct"),
        percent("fail_count", "decision_inspections").alias("fail_pct"),
        percent("conditional_pass_count", "decision_inspections").alias("conditional_pass_pct"),
        percent("reported_violation_text_count", "total_inspections").alias("reported_violation_text_pct"),
    )


def save_gold(frame, name):
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))


RULE_CHANGE = date(2018, 7, 1)
POST_CHANGE = "on_or_after_2018_07_01"
silver = spark.table(table("silver_inspections")).withColumn(
    "rule_era",
    F.when(F.col("inspection_date") < F.lit(RULE_CHANGE), "before_2018_07_01").otherwise(POST_CHANGE),
)
save_gold(outcomes(silver), "gold_kpis")
save_gold(outcomes(silver, "inspection_month", "rule_era"), "gold_monthly_outcomes")
save_gold(outcomes(silver, "rule_era", "risk_level"), "gold_risk_outcomes")
save_gold(outcomes(silver, "rule_era", "facility_group"), "gold_facility_outcomes")
save_gold(silver.groupBy("rule_era", "outcome").count(), "gold_all_outcomes")

display(spark.table(table("gold_kpis")))
display(spark.table(table("gold_all_outcomes")).orderBy("rule_era", F.desc("count")))
display(spark.table(table("gold_monthly_outcomes")).orderBy("inspection_month"))
display(spark.table(table("gold_risk_outcomes")).orderBy("rule_era", "risk_level"))
display(spark.table(table("gold_facility_outcomes")).where("decision_inspections >= 100")
        .orderBy("rule_era", F.desc("fail_pct"), "facility_group"))

# COMMAND ----------

# A new segment begins at a pipe followed by a numbered item.
# Preserve text pipes that are not followed by an item number.
parts = silver.where(F.col("violations_text").isNotNull()).select(
    "inspection_id", "rule_era", "outcome", "is_decision",
    F.explode(F.split("violations_text", r"\|(?=\s*\d{1,3}\s*\.)")).alias("part"),
)
coded = (
    parts.withColumn("code_text", F.regexp_extract("part", r"^\s*(\d{1,3})\s*\.", 1))
    .where(F.col("code_text") != "")
    .withColumn("violation_code", F.col("code_text").cast("int"))
    .where(F.col("violation_code") > 0)
    .withColumn("description",
                F.trim(F.regexp_replace(F.regexp_replace("part", r"^\s*\d{1,3}\s*\.\s*", ""),
                                        r"(?is)\s*-\s*comments\s*:.*$", "")))
    .groupBy("inspection_id", "rule_era", "outcome", "is_decision", "violation_code")
    .agg(F.min("description").alias("example_description"))
)
parsed_ids = coded.select("inspection_id").distinct().withColumn("has_code", F.lit(True))
coverage = silver.join(parsed_ids, "inspection_id", "left").groupBy("rule_era", "outcome").agg(
    F.count("*").alias("inspections"),
    count_where(F.col("violations_text").isNotNull(), "with_reported_text"),
    count_where(F.col("has_code"), "with_parsed_code"),
    count_where(F.col("violations_text").isNotNull() & F.col("has_code").isNull(), "text_without_parsed_code"),
)
save_gold(coverage, "gold_violation_coverage")

denominators = silver.where(F.col("is_decision")).groupBy("rule_era").agg(
    count_where(F.col("outcome") == "Fail", "failed_inspections"),
    count_where(F.col("outcome") != "Fail", "passed_or_conditional_inspections"),
)
violation_counts = coded.groupBy("rule_era", "violation_code").agg(
    F.min("example_description").alias("example_description"),
    F.count("*").alias("inspections_with_code"),
    count_where(F.col("outcome") == "Fail", "failures_with_code"),
    count_where(F.col("is_decision") & (F.col("outcome") != "Fail"), "passes_with_code"),
)
violation_patterns = (
    violation_counts.join(denominators, "rule_era", "left")
    .withColumn("fail_with_code_pct", percent("failures_with_code", "failed_inspections"))
    .withColumn("pass_with_code_pct", percent("passes_with_code", "passed_or_conditional_inspections"))
    .withColumn("fail_minus_pass_pp", F.round(F.col("fail_with_code_pct") - F.col("pass_with_code_pct"), 2))
)
save_gold(violation_patterns, "gold_violation_patterns")

display(spark.table(table("gold_violation_coverage")).orderBy("rule_era", "outcome"))
violations = spark.table(table("gold_violation_patterns"))
for era in ("before_2018_07_01", POST_CHANGE):
    print("Common recorded violation codes in era:", era)
    display(violations.where(F.col("rule_era") == era)
            .orderBy(F.desc("inspections_with_code"), "violation_code").limit(10))

# COMMAND ----------

# These tables supply evidence for three findings. The report values come from this run.
months = spark.table(table("gold_monthly_outcomes"))
month_span = months.agg(F.min("inspection_month"), F.max("inspection_month")).first()
eligible_months = months.where(
    (F.col("rule_era") == POST_CHANGE)
    & (F.col("decision_inspections") >= 100)
    & (F.col("inspection_month") > F.lit(month_span[0]))
    & (F.col("inspection_month") < F.lit(month_span[1]))
)
print("E1: highest and lowest eligible failure-rate months in the newer rule era")
print("Highest")
display(eligible_months.orderBy(F.desc("fail_pct"), "inspection_month").limit(1))
print("Lowest")
display(eligible_months.orderBy("fail_pct", F.desc("inspection_month")).limit(1))

print("E2: failure rates for risk levels with at least 100 decisions in the newer rule era")
risk_evidence = (
    spark.table(table("gold_risk_outcomes"))
    .where((F.col("rule_era") == POST_CHANGE) & (F.col("decision_inspections") >= 100)
           & (F.col("risk_level") != "Unknown"))
    .orderBy(F.desc("fail_pct"), "risk_level")
)
display(risk_evidence)

print("E3: codes with the largest recorded prevalence gap in the newer rule era")
display(violations.where((F.col("rule_era") == POST_CHANGE) & (F.col("failures_with_code") >= 20))
        .orderBy(F.col("fail_minus_pass_pp").desc_nulls_last(), "violation_code").limit(10))
