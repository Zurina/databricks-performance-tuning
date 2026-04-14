# Databricks notebook source
# Read the input path from the task value
house = dbutils.widgets.get("house") if dbutils.widgets.get("house") else "{{tasks.read_run_config.values.house}}"
print(house)

# COMMAND ----------

# Read data from the hogwarts_houses table filtered by house_name
df = spark.table("databricks_performance_tuning.harry_potter.hogwarts_houses").filter(f"house_name = '{house}'")

display(df)