# Databricks notebook source
catalog = "databricks_performance_tuning"
schema = "harry_potter"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary statistics for houses with Phoenix Feather wand core and >10 Hogsmeade visits

# COMMAND ----------

# Summary statistics for houses with Phoenix Feather wand core and >10 Hogsmeade visits
query = f"""
SELECT
  house,
  COUNT(*) AS num_students,
  AVG(owls_score) AS avg_owls,
  AVG(newts_score) AS avg_newts,
  SUM(CASE WHEN is_dumbledores_army THEN 1 ELSE 0 END) AS dumbledores_army_count,
  SUM(CASE WHEN is_death_eater THEN 1 ELSE 0 END) AS death_eater_count
FROM {catalog}.{schema}.harry_potter_characters
WHERE graduation_year BETWEEN 2000 AND 2030
  AND wand_core = 'Phoenix Feather'
  AND hogsmeade_visits > 10
GROUP BY house
ORDER BY avg_owls DESC
"""

spark.sql(query)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example of a CREATE TABLE AS SELECT (CTAS) statement to showcase Photon performance on DML:
# MAGIC

# COMMAND ----------

# Example of a CREATE TABLE AS SELECT (CTAS) statement to showcase Photon performance on DML:
import random
import string

random_table_suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=8))
random_table_name = f"harry_potter_characters_ctas_{random_table_suffix}"
print(f"Random table name: {random_table_name}")

merge_query = f"""
CREATE TABLE {catalog}.{schema}.{random_table_name} AS
SELECT
  c.*,
  CASE
    WHEN c.house = 'Gryffindor' AND c.galleons > 500 THEN 'Fizzing Whizzbees'
    ELSE c.favorite_candy
  END AS favorite_candy_updated,
  AVG(c.owls_score) OVER (PARTITION BY c.house) AS avg_owls_by_house,
  COUNT(*) OVER (PARTITION BY c.house) AS num_students_by_house
FROM {catalog}.{schema}.harry_potter_characters c
JOIN {catalog}.{schema}.hogwarts_houses h
  ON c.house = h.house_name
WHERE c.graduation_year BETWEEN 2000 AND 2020
  AND c.wand_core = 'Phoenix Feather'
  AND c.hogsmeade_visits > 10
"""

spark.sql(merge_query)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top 5 students with highest galleons and their house

# COMMAND ----------

# Top 5 students with highest galleons and their house
top_galleons_query = f"""
SELECT character_name, house, galleons
FROM {catalog}.{schema}.harry_potter_characters
WHERE graduation_year BETWEEN 2000 AND 2020
ORDER BY galleons DESC
LIMIT 5
"""
display(spark.sql(top_galleons_query))



# COMMAND ----------

# MAGIC %md
# MAGIC ## Count of muggle-born students per house

# COMMAND ----------

# Count of muggle-born students per house
muggle_born_query = f"""
SELECT house, COUNT(*) AS muggle_born_count
FROM {catalog}.{schema}.harry_potter_characters
WHERE is_muggle_born = TRUE
GROUP BY house
ORDER BY muggle_born_count DESC
"""
display(spark.sql(muggle_born_query))



# COMMAND ----------

# MAGIC %md
# MAGIC ## Average number of detentions by favorite subject

# COMMAND ----------

# Average number of detentions by favorite subject
detentions_by_subject_query = f"""
SELECT favorite_subject, AVG(number_of_detentions) AS avg_detentions
FROM {catalog}.{schema}.harry_potter_characters
WHERE graduation_year BETWEEN 2000 AND 2020
GROUP BY favorite_subject
ORDER BY avg_detentions DESC
"""
display(spark.sql(detentions_by_subject_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Most popular pet type by house
# MAGIC

# COMMAND ----------

# Most popular pet type by house
popular_pet_query = f"""
SELECT house, pet_type, COUNT(*) AS pet_count
FROM {catalog}.{schema}.harry_potter_characters
WHERE pet_type IS NOT NULL
GROUP BY house, pet_type
QUALIFY ROW_NUMBER() OVER (PARTITION BY house ORDER BY pet_count DESC) = 1
ORDER BY house
"""
display(spark.sql(popular_pet_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Find the top 3 houses with the highest average number of detentions per character,
# MAGIC ## and for each, list the top 2 characters with the most detentions in that house,
# MAGIC ## along with the overall house average and the difference from the house average.

# COMMAND ----------

# Find the top 3 houses with the highest average number of detentions per character,
# and for each, list the top 2 characters with the most detentions in that house,
# along with the overall house average and the difference from the house average.

from pyspark.sql import functions as F, Window

df = spark.table(f"{catalog}.{schema}.harry_potter_characters")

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