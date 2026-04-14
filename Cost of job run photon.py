# Databricks notebook source
# DBTITLE 1,Cell 1
query = """
SELECT 
  workspace_id,
  usage_metadata['job_id'] AS job_id,
  usage_metadata['job_run_id'] AS run_id,
  sku_name,
  usage_unit,
  usage_quantity,
  *
FROM system.billing.usage
WHERE usage_metadata['job_run_id'] = '53644078011220'
  AND usage_unit = 'DBU'
"""

df = spark.sql(query)
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# https://adb-7405613192560222.2.azuredatabricks.net/jobs/116657683245468/runs/53644078011220?o=7405613192560222