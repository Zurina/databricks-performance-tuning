# Databricks notebook source
# MAGIC %md
# MAGIC # Find the most popular patronus

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find the most popular patronus and how many characters have it
# MAGIC SELECT
# MAGIC   patronus,
# MAGIC   COUNT(*) AS num_characters
# MAGIC FROM
# MAGIC   databricks_performance_tuning.harry_potter.harry_potter_characters
# MAGIC WHERE
# MAGIC   patronus IS NOT NULL AND patronus != ''
# MAGIC GROUP BY
# MAGIC   patronus
# MAGIC ORDER BY
# MAGIC   num_characters DESC
# MAGIC LIMIT 5;
# MAGIC