# Databricks notebook source
catalog = "databricks_performance_tuning"
schema = "harry_potter"
table = "harry_potter_characters"
houses = "hogwarts_houses"

# COMMAND ----------

dbutils.widgets.text("house_name", "")
house_name = dbutils.widgets.get("house_name")
print(house_name)

# COMMAND ----------

# DBTITLE 1,Cell 2
# Example logic for a Lakeflow "for each" task, parameterized by house_name
# The parameter 'house_name' will be passed in by the Lakeflow job

query = f"""
SELECT
  c.pet_name,
  c.house,
  h.house_name,
  h.colors,
  h.mascot,
  h.founder,
  c.blood_status,
  c.year_of_birth,
  CASE
    WHEN c.house = 'Gryffindor' THEN 'Brave'
    WHEN c.house = 'Slytherin' THEN 'Ambitious'
    WHEN c.house = 'Ravenclaw' THEN 'Wise'
    WHEN c.house = 'Hufflepuff' THEN 'Loyal'
    ELSE 'Unknown'
  END AS house_trait,
  c.year_of_birth,
  current_timestamp() AS query_time
FROM {catalog}.{schema}.{table} c
LEFT JOIN {catalog}.{schema}.{houses} h
  ON c.house = h.house_name
WHERE c.house = '{house_name}'
  AND c.year_of_birth IS NOT NULL
ORDER BY c.year_of_birth DESC
LIMIT 10
"""

df = spark.sql(query)
df = df.withColumn("age_in_2026", 2026 - df["year_of_birth"])
display(df)