# Databricks notebook source
from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/zomato_db/bronze/zomato.csv"
df = (
    spark.read.option("header", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv(raw_path)
)
display(df.limit(5))

# COMMAND ----------

silver_df = (
    df.select(
        F.col("name").alias("restaurant_name"),
        F.col("online_order"),
        F.col("book_table"),
        F.expr(
            "try_cast(trim(split(rate, '/')[0]) as double)"
        ).alias("rating"),
        F.expr("try_cast(votes as int)").alias("votes"),
        F.col("location"),
        F.col("rest_type").alias("restaurant_type"),
        F.col("cuisines"),
       F.regexp_replace(F.col("approx_cost(for two people)"), ",", "")
        .try_cast("int")
        .alias("cost_for_two"),
        F.col("listed_in(type)").alias("dining_type"),
        F.col("listed_in(city)").alias("city"),
    )
    .dropna(subset=["restaurant_name", "location"])
    .dropDuplicates(["restaurant_name", "location"])
)

# COMMAND ----------

silver_df.write.format("delta").mode("overwrite").save(
    "/Volumes/workspace/zomato_db/silver/zomato_clean"
)
silver_df.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.zomato_db.silver_zomato"
)

# COMMAND ----------

display(silver_df.limit(10))

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# 1. Read from Bronze Delta Table
bronze_df = spark.table("workspace.zomato_db.bronze_zomato")

# 2. Clean & Standardize
cleaned_all = (
bronze_df.select(
F.col("name").alias("restaurant_name"),
F.col("online_order"),
F.col("book_table"),
F.expr("try_cast(trim(split(rate, '/')[0]) as double)").alias("rating"),
F.expr("try_cast(votes as int)").alias("votes"),
F.col("location"),
F.col("rest_type").alias("restaurant_type"),
F.col("cuisines"),
F.regexp_replace(F.col("approx_costfor_two_people"), ",", "")
.try_cast("int")
.alias("cost_for_two"),
F.col("listed_intype").alias("dining_type"),
F.col("listed_incity").alias("city"),
)
.withColumn("processed_timestamp", F.current_timestamp())
)

# 3. Bad Records -> Quarantine Table
quarantine_df = cleaned_all.filter(
F.col("restaurant_name").isNull() | F.col("location").isNull()
)
quarantine_df.write.format("delta").mode("overwrite").saveAsTable(
"workspace.zomato_db.quarantine_zomato"
)

# 4. Valid Records -> Deduplicate & MERGE INTO Silver Table
valid_silver_df = cleaned_all.filter(
F.col("restaurant_name").isNotNull() & F.col("location").isNotNull()
).dropDuplicates(["restaurant_name", "location"])

target_table = DeltaTable.forName(spark, "workspace.zomato_db.silver_zomato")

(
target_table.alias("target")
.merge(
valid_silver_df.alias("source"),
"target.restaurant_name = source.restaurant_name AND target.location = source.location",
)
.whenMatchedUpdateAll()
.whenNotMatchedInsertAll()
.execute()
)

print(f"Quarantined bad rows: {quarantine_df.count()}")
print(f"Merged valid rows: {valid_silver_df.count()}")

# COMMAND ----------

