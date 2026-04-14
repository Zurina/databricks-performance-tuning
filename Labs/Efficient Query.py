# Databricks notebook source
catalog = "databricks_performance_tuning"
schema = "harry_potter"
table = "harry_potter_characters"

# COMMAND ----------

# MAGIC %md
# MAGIC ##### The query below demonstrates predicate pushdown, which means that a filter condition (such as `LENGTH(pet_name) > 3` is applied directly at the data source. This reduces the amount of data transferred and processed by only retrieving rows that match the filters, resulting in more efficient query execution and faster performance.

# COMMAND ----------

# MAGIC %md
# MAGIC **Limitations for Predicate Pushdown**
# MAGIC
# MAGIC Predicate pushdown is not possible when queries include:
# MAGIC - User-Defined Functions (UDFs): Custom logic blocks pushdown and force row-by-row processing.
# MAGIC - Non-deterministic functions: Functions like `rand()` or `current_timestamp()` prevent pushdown.
# MAGIC - Complex subqueries or joins in filter conditions.
# MAGIC - Heavy regular expressions or pattern matching.
# MAGIC - Metadata lookups (e.g., `information_schema` queries, user profile checks).
# MAGIC - Dynamic SQL generation.
# MAGIC
# MAGIC To maximize pushdown, use simple, deterministic, built-in SQL expressions in your filters.

# COMMAND ----------

# Efficient query for predicate pushdown
query = f"""
SELECT *
FROM {catalog}.{schema}.{table}
WHERE LENGTH(pet_name) > 3
"""

df = spark.sql(query)
display(df)