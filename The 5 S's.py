# Databricks notebook source
# DBTITLE 1,Introduction
# MAGIC %md
# MAGIC # Performance Optimization: The 5 S's
# MAGIC
# MAGIC Using Harry Potter data to demonstrate:
# MAGIC 1. **Skew** - Uneven data distribution
# MAGIC 2. **Spill** - Memory management
# MAGIC 3. **Shuffle** - Data movement across cluster
# MAGIC 4. **Serialization** - Data conversion overhead
# MAGIC 5. **Storage** - File sizing and formats

# COMMAND ----------

# DBTITLE 1,Setup
# Import necessary libraries
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Set the table name
table_name = "databricks_performance_tuning.harry_potter.harry_potter_characters"

# COMMAND ----------

# DBTITLE 1,S1: Skew
# MAGIC %md
# MAGIC ## 1. Skew - Data Distribution
# MAGIC
# MAGIC **Problem**: Uneven data distribution causes some tasks to process far more data than others.
# MAGIC
# MAGIC **Solution**: Repartition data evenly to balance workload.

# COMMAND ----------

# DBTITLE 1,Skew Example
# Repartition to distribute data evenly
df = spark.table(table_name)
balanced_df = df.repartition(8, "house")

print(f"Partitions: {balanced_df.rdd.getNumPartitions()}")

# Check distribution across partitions
partition_counts = (
    balanced_df
    .withColumn("partition_id", F.spark_partition_id())
    .groupBy("partition_id").count()
    .orderBy("partition_id")
)

display(partition_counts)

print("\n📊 How to see skew:")
print("• Spark UI → Stages → Tasks: Look for tasks with much longer duration or higher row count handling")
print("• Skew can cause some tasks to run much longer, delaying overall job completion")

# COMMAND ----------

# DBTITLE 1,S2: Spill
# MAGIC %md
# MAGIC ## 2. Spill - Memory Management
# MAGIC
# MAGIC **Problem**: When data doesn't fit in memory, Spark spills to disk, significantly increasing runtime.
# MAGIC
# MAGIC **Solution**: Aggregate in Spark, avoid `.collect()` on large data, use broadcast for small tables.

# COMMAND ----------

# DBTITLE 1,Spill Example
# Aggregate in Spark instead of collecting to driver
house_stats = (
    spark.table(table_name)
    .filter(F.col("house").isNotNull())
    .groupBy("house")
    .agg(
        F.count("*").alias("count"),
        F.avg("owls_score").alias("avg_owls")
    )
    .orderBy(F.desc("avg_owls"))
)

display(house_stats)

print("\n📊 How to see spill:")
print("• Spark UI → Stages → Spill (Memory): Shows data spilled from memory to disk")
print("• Spark UI → Stages → Spill (Disk): Shows data spilled from disk to storage")

# COMMAND ----------

# DBTITLE 1,S3: Shuffle
# MAGIC %md
# MAGIC ## 3. Shuffle - Data Movement
# MAGIC
# MAGIC **Problem**: Data movement across the cluster (joins, groupBy, orderBy) creates heavy network and disk I/O.
# MAGIC
# MAGIC **Solution**: Use broadcast joins for small tables, reduce shuffle partitions, filter early.

# COMMAND ----------

# DBTITLE 1,Shuffle Example
# Use broadcast join to avoid shuffle for small dimension table
from pyspark.sql.functions import broadcast

houses_df = spark.table("databricks_performance_tuning.harry_potter.hogwarts_houses")

# Broadcast the small table to avoid shuffle
result = (
    spark.table(table_name)
    .join(broadcast(houses_df), F.col("house") == F.col("house_name"), "left")
    .select("character_name", "house_name", "colors", "mascot")
)

display(result.limit(10))

print("\n📊 How to see shuffle:")
print("• Spark UI → Stages → Shuffle Read/Write: Shows data moved between tasks and across executors")
print("• SQL Tab → Query plan: Look for 'Exchange' operations (indicates shuffle)")
print("• Broadcast joins show 'BroadcastExchange' instead of 'Exchange'")

# COMMAND ----------

# DBTITLE 1,S4: Serialization
# MAGIC %md
# MAGIC ## 4. Serialization - Data Conversion Overhead
# MAGIC
# MAGIC **Problem**: Converting data between JVM and Python (especially with Python UDFs) adds overhead.
# MAGIC
# MAGIC **Solution**: Use built-in Spark functions instead of UDFs when possible.

# COMMAND ----------

# DBTITLE 1,Serialization Example
# Use built-in Spark functions instead of UDFs
# Example: Categorize students by OWLs score

result = (
    spark.table(table_name)
    .withColumn(
        "performance",
        F.when(F.col("owls_score") >= 9, "Outstanding")
        .when(F.col("owls_score") >= 7, "Exceeds Expectations")
        .when(F.col("owls_score") >= 5, "Acceptable")
        .otherwise("Poor")
    )
    .select("character_name", "house", "owls_score", "performance")
)

display(result.limit(10))

print("\n📊 How to see serialization overhead:")
print("• Spark UI → Stages → Task Deserialization Time: High values indicate overhead")
print("• Python UDFs show 'BatchEvalPython' in query plan (slower than native functions)")
print("• Compare execution time: UDFs vs built-in functions for same logic")

# COMMAND ----------

# DBTITLE 1,S5: Storage
# MAGIC %md
# MAGIC ## 5. Storage - File Sizing and Formats
# MAGIC
# MAGIC **Problem**: Poor file sizing or too many small files leads to inefficient reads and shuffles.
# MAGIC
# MAGIC **Solution**: Use Parquet/Delta, partition by frequently filtered columns, optimize file sizes.

# COMMAND ----------

# DBTITLE 1,Storage Example
# Partition by frequently filtered column
partitioned_path = "/tmp/harry_potter_partitioned"

spark.table(table_name).write.mode("overwrite").partitionBy("house").parquet(partitioned_path)

print("✅ Data partitioned by 'house' for faster filtered queries")
print("✅ Use Delta Lake for ACID transactions and automatic file optimization")

print("\n📊 How to see storage issues:")
print("• Spark UI → SQL Tab → Scan: Shows number of files read and data size")
print("• Too many small files = high task overhead (look for thousands of tiny files)")
print("• DESCRIBE DETAIL table_name: Shows file count and sizes in Delta tables")
print("• Partition pruning visible in query plan when filtering by partition column")

# COMMAND ----------

# DBTITLE 1,Summary
# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | S | Problem | Solution |
# MAGIC |---|---------|----------|
# MAGIC | **Skew** | Uneven data distribution | Repartition data evenly |
# MAGIC | **Spill** | Data doesn't fit in memory | Aggregate in Spark, use broadcast |
# MAGIC | **Shuffle** | Heavy network/disk I/O | Broadcast joins, filter early |
# MAGIC | **Serialization** | JVM/Python conversion overhead | Use built-in Spark functions |
# MAGIC | **Storage** | Too many small files | Use Parquet/Delta, partition wisely |

# COMMAND ----------

