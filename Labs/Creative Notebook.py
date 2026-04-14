# Databricks notebook source
# DBTITLE 1,Course Exercise Instructions
# MAGIC %md
# MAGIC # Creative Notebook Exercise
# MAGIC
# MAGIC ## Objective
# MAGIC Create a query against the Harry Potter delta table using either **SQL** or **Python** to demonstrate your understanding of data analysis and performance optimization.
# MAGIC
# MAGIC ## Instructions
# MAGIC
# MAGIC ### Step 1: Write Your Query
# MAGIC Create a query in either:
# MAGIC * **SQL** - Use Spark SQL syntax to query the Harry Potter table
# MAGIC * **Python** - Use PySpark DataFrame API to analyze the data
# MAGIC
# MAGIC ### Step 2: Run Your Query
# MAGIC Execute your query and examine the results.
# MAGIC
# MAGIC ### Step 3: Analyze Performance Using the 5 S's
# MAGIC After running your query, evaluate its performance by checking for the **5 S's**:
# MAGIC
# MAGIC 1. **Skew** – Uneven data distribution causes some tasks to process far more data than others, slowing down jobs
# MAGIC
# MAGIC 2. **Spill** – When data doesn't fit in memory, Spark spills to disk, significantly increasing runtime
# MAGIC
# MAGIC 3. **Shuffle** – Data movement across the cluster (for joins, groupBy, orderBy) creates heavy network and disk I/O
# MAGIC
# MAGIC 4. **Serialization** – Converting data between JVM and Python (especially with Python UDFs) adds overhead
# MAGIC
# MAGIC 5. **Storage** – Poor file sizing or too many small files leads to inefficient reads and shuffles
# MAGIC
# MAGIC ### Step 4: Try to play around with it
# MAGIC
# MAGIC Change your query. You can also create a new table based on the Harry Potter Delta Table. See how partitions are etc (based on your query).
# MAGIC
# MAGIC ### Resources
# MAGIC For detailed guidance on how to check for each of these performance issues, refer to the [The 5 S's](https://adb-7405613192560222.2.azuredatabricks.net/editor/notebooks/2972227283904263?o=7405613192560222#command/7095405733082218) notebook.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Your Work Below
# MAGIC Add your query and analysis in the cells below this one.

# COMMAND ----------

