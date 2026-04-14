# Databricks notebook source
# MAGIC %md
# MAGIC # Highest average number of detentions per character

# COMMAND ----------

catalog = "databricks_performance_tuning"
schema = "harry_potter"
table = "harry_potter_characters"

# COMMAND ----------

# Find the top 3 houses with the highest average number of detentions per character,
# and for each, list the top 2 characters with the most detentions in that house,
# along with the overall house average and the difference from the house average.

from pyspark.sql import functions as F, Window

df = spark.table(f"{catalog}.{schema}.{table}")

appearance_col = "number_of_detentions"

# Compute average detentions per house
house_avg = df.groupBy("house").agg(
    F.avg(appearance_col).alias("house_avg_detentions"),
    F.count("*").alias("num_characters")
)

# Get top 3 houses by average detentions
top_houses = house_avg.orderBy(F.desc("house_avg_detentions")).limit(3).select("house")

# Join to filter only top houses
df_top = df.join(top_houses, on="house", how="inner")

# Compute difference from house average
df_with_avg = df_top.join(house_avg, on="house", how="left") \
    .withColumn("detention_diff_from_avg", F.col(appearance_col) - F.col("house_avg_detentions"))

# Window to rank characters within each house by detentions
w = Window.partitionBy("house").orderBy(F.desc(appearance_col), F.col("character_name"))

# Select top 2 characters per house
result = df_with_avg.withColumn("rank_in_house", F.row_number().over(w)) \
    .filter(F.col("rank_in_house") <= 2) \
    .select(
        "house",
        "character_name",
        appearance_col,
        "house_avg_detentions",
        "detention_diff_from_avg"
    ) \
    .orderBy("house", F.desc(appearance_col))

display(result)