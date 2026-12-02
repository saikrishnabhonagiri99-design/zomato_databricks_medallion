# Databricks notebook source
from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/zomato_db/bronze/zomato.csv"

raw_df = (
spark.read.option("header", "true")
.option("multiLine", "true")
.option("escape", '"')
.csv(raw_path)
.withColumn("ingestion_timestamp", F.current_timestamp())
.withColumn("source_file", F.col("_metadata.file_path"))
)

display(raw_df.limit(5))

# COMMAND ----------

bronze_df = raw_df.toDF(*[
c.replace(" ", "_").replace("(", "").replace(")", "").replace("-", "_")
for c in raw_df.columns
])

bronze_df.write.format("delta").mode("overwrite").saveAsTable(
"workspace.zomato_db.bronze_zomato"
)
print(f"Total Bronze rows ingested: {bronze_df.count()}")

# COMMAND ----------

