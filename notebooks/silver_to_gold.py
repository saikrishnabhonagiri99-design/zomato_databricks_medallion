# Databricks notebook source
from pyspark.sql import functions as F

silver_df = spark.table("workspace.zomato_db.silver_zomato")

# COMMAND ----------

gold_city_df = (
    silver_df.groupBy("city")
    .agg(
        F.count("restaurant_name").alias("total_restaurants"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
        F.round(F.avg("cost_for_two"), 0).alias("avg_cost_for_two"),
        F.sum("votes").alias("total_votes"),
    )
    .orderBy(F.desc("total_restaurants"))
)

# COMMAND ----------

gold_city_df.write.format("delta").mode("overwrite").save(
    "/Volumes/workspace/zomato_db/gold/city_summary"
)
gold_city_df.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.zomato_db.gold_city_summary"
)
display(gold_city_df)

# COMMAND ----------

# 1. Compact small files & co-locate data by city for faster queries
spark.sql("OPTIMIZE workspace.zomato_db.silver_zomato ZORDER BY (city)")

# 2. View full ACID transaction log & version history (Time Travel)
display(spark.sql("DESCRIBE HISTORY workspace.zomato_db.silver_zomato"))

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver_df = spark.table("workspace.zomato_db.silver_zomato")

# 1. Dimension Table: dim_city
dim_city = (
silver_df.select("city")
.distinct()
.withColumn("city_id", F.row_number().over(Window.orderBy("city")))
)
dim_city.write.format("delta").mode("overwrite").saveAsTable(
"workspace.zomato_db.dim_city"
)

# 2. Dimension Table: dim_restaurant
dim_restaurant = (
silver_df.select(
"restaurant_name",
"location",
"restaurant_type",
"cuisines",
"online_order",
"book_table",
)
.dropDuplicates(["restaurant_name", "location"])
.withColumn(
"restaurant_id",
F.row_number().over(Window.orderBy("restaurant_name", "location")),
)
)
dim_restaurant.write.format("delta").mode("overwrite").saveAsTable(
"workspace.zomato_db.dim_restaurant"
)

# 3. Fact Table: fact_zomato_metrics (Joined with Surrogate Keys)
fact_metrics = (
silver_df.join(dim_city, on="city", how="inner")
.join(dim_restaurant, on=["restaurant_name", "location"], how="inner")
.select(
"restaurant_id",
"city_id",
"dining_type",
"rating",
"votes",
"cost_for_two",
F.current_timestamp().alias("loaded_timestamp"),
)
)
fact_metrics.write.format("delta").mode("overwrite").saveAsTable(
"workspace.zomato_db.fact_zomato_metrics"
)

print(
f"dim_city: {dim_city.count()} | dim_restaurant: {dim_restaurant.count()} | fact_metrics: {fact_metrics.count()}"
)

# COMMAND ----------

