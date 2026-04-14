# Databricks notebook source
# MAGIC %md
# MAGIC # Aggregate house-level statistics

# COMMAND ----------

catalog = "databricks_performance_tuning"
schema = "harry_potter"
table = "harry_potter_characters"

# COMMAND ----------

# Aggregate house-level statistics for Harry Potter characters
query = f"""
SELECT
  house,
  COUNT(*) AS num_characters,
  AVG(owls_score) AS avg_owls_score,
  AVG(newts_score) AS avg_newts_score,
  MAX(galleons) AS richest_galleons,
  COUNT(DISTINCT pet_type) AS unique_pet_types,
  SUM(CASE WHEN is_muggle_born THEN 1 ELSE 0 END) AS muggle_born_count,
  COUNT(DISTINCT favorite_spell) AS unique_spells,
  MAX(graduation_year) AS latest_graduation_year
FROM {catalog}.{schema}.{table}
WHERE house IS NOT NULL
GROUP BY house
ORDER BY num_characters DESC
"""

df = spark.sql(query)
display(df)