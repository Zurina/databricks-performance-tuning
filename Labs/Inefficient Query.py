# Databricks notebook source
catalog = "databricks_performance_tuning"
schema = "harry_potter"
table = "harry_potter_characters"

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Python UDFs are black boxes to Spark's Catalyst optimizer - it can't analyze or optimize them
# MAGIC ##### The filter get_name_length(pet_name) > 3 must be evaluated after reading all data from storage
# MAGIC ##### Spark will read the entire table first, then apply the UDF filter in memory row-by-row
# MAGIC ##### Spark must scan all data, serialize it, send it to a Python process, and filter it row-by-row, which is slow.

# COMMAND ----------

# DBTITLE 1,Cell 2
from pyspark.sql.functions import udf
from pyspark.sql.types import IntegerType

# Define a Python UDF - this CANNOT be pushed down to storage
@udf(returnType=IntegerType())
def get_name_length(name):
    return len(name) if name is not None else 0

# Register the UDF so it can be used in SQL
spark.udf.register("get_name_length", get_name_length)

# Inefficient query: UDF prevents predicate pushdown
query = f"""
SELECT *
FROM {catalog}.{schema}.{table}
WHERE get_name_length(pet_name) > 3
"""

df = spark.sql(query)
display(df)