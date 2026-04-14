# Databricks notebook source
import random
import string

# Generate a random suffix for the table name
table_suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=8))
table_name = f"databricks_performance_tuning.harry_potter.lc_{table_suffix}"

print(f"Creating table: {table_name}")

# COMMAND ----------

# Create a new table with filtered data from the Harry Potter characters table
# Filter: Only Gryffindor students who are in Dumbledore's Army
spark.sql(f"""
  CREATE TABLE {table_name}
  USING DELTA
  AS
  SELECT *
  FROM databricks_performance_tuning.harry_potter.harry_potter_characters
  WHERE house = 'Gryffindor' AND is_dumbledores_army = true
""")

print(f"Table {table_name} created successfully!")

# Display initial row count
initial_count = spark.table(table_name).count()
print(f"Initial row count: {initial_count}")

# COMMAND ----------

# DBTITLE 1,Insert data multiple times to create versions
# Insert additional rows multiple times to create a table with multiple versions
# This simulates a real-world scenario where data grows over time

print("Inserting data to create multiple versions...\n")

for i in range(1, 6):
    spark.sql(f"""
      INSERT INTO {table_name}
      SELECT 
        character_id + {i * 10000000} as character_id,
        CONCAT('Copy_', character_name, '_{i}') as character_name,
        house,
        year_of_birth + {i},
        is_muggle_born,
        wand_wood,
        wand_core,
        wand_length,
        patronus,
        favorite_subject,
        quidditch_position,
        pet_type,
        pet_name,
        best_friend,
        enemy,
        favorite_spell,
        owls_score,
        newts_score,
        is_dumbledores_army,
        is_death_eater,
        blood_status,
        date_of_enrollment,
        graduation_year + {i},
        animagus_form,
        boggart,
        favorite_professor,
        number_of_detentions,
        galleons,
        favorite_candy,
        hogsmeade_visits
      FROM {table_name}
      WHERE character_id < 5000000
      LIMIT 50
    """)
    print(f"Insert iteration {i} completed")

final_count = spark.table(table_name).count()
print(f"\nFinal row count: {final_count}")

# COMMAND ----------

# DBTITLE 1,Check table details before clustering
# Check current table state before enabling clustering
print("=== Table Details Before Clustering ===")
detail_before = spark.sql(f"DESCRIBE DETAIL {table_name}")
display(detail_before.select(
    "name",
    "format",
    "numFiles",
    "sizeInBytes",
    "clusteringColumns"
))

print("\nNote: clusteringColumns is empty - no clustering enabled yet")

# COMMAND ----------

# DBTITLE 1,Enable manual liquid clustering
# Enable liquid clustering with manually specified columns
# Choose columns based on common query patterns

print("=== Enabling Manual Liquid Clustering ===")
print("\nClustering columns: house, year_of_birth")
print("\nWhy these columns?")
print("  • 'house' - Low cardinality (4 houses), frequently filtered in queries")
print("  • 'year_of_birth' - Good for range queries and temporal filtering")
print("\nBenefits:")
print("  • Improved data skipping for queries filtering on these columns")
print("  • Better compression due to similar data co-location")
print("  • Faster query performance\n")

spark.sql(f"""
  ALTER TABLE {table_name}
  CLUSTER BY (house, year_of_birth)
""")

print("✓ Manual liquid clustering enabled!")

# COMMAND ----------

# DBTITLE 1,Verify clustering configuration
# Check that clustering has been enabled
print("=== Clustering Configuration ===")
clustering_info = spark.sql(f"DESCRIBE DETAIL {table_name}")
display(clustering_info.select(
    "name",
    "clusteringColumns",
    "clusterByAuto"
))

print("\n✓ Clustering columns are now set!")
print("✓ clusterByAuto is false (using manual keys)")

# COMMAND ----------

# DBTITLE 1,Trigger clustering with OPTIMIZE
# Run OPTIMIZE to trigger liquid clustering
# This reorganizes data based on the clustering keys

print("=== Running OPTIMIZE to Trigger Clustering ===")
print("This will cluster data by house and year_of_birth...\n")

import time
start_time = time.time()

optimize_result = spark.sql(f"OPTIMIZE {table_name}")
display(optimize_result)

end_time = time.time()
print(f"\n✓ Clustering completed in {end_time - start_time:.2f} seconds")
print("\nData is now physically organized by clustering keys!")

# COMMAND ----------

# DBTITLE 1,Compare table metrics after clustering
# Check table details after clustering
print("=== Table Details After Manual Clustering ===")
detail_after = spark.sql(f"DESCRIBE DETAIL {table_name}")
display(detail_after.select(
    "format",
    "numFiles",
    "sizeInBytes",
    "clusteringColumns"
))

# Show recent operations in history
print("\n=== Recent Operations ===")
history = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 5")
display(history.select(
    "version",
    "timestamp",
    "operation",
    "operationMetrics"
))

# COMMAND ----------

# DBTITLE 1,Enable automatic liquid clustering
# Switch to automatic liquid clustering
# Databricks will intelligently choose clustering keys based on query patterns

print("=== Enabling Automatic Liquid Clustering ===")
print("\nWhat is CLUSTER BY AUTO?")
print("  • Databricks analyzes your query workload automatically")
print("  • Selects optimal clustering keys based on usage patterns")
print("  • Adapts to changing query patterns over time")
print("  • Only changes keys when cost-beneficial")
print("\nRequirements:")
print("  • Databricks Runtime 15.4 LTS or above ✓ (you're on 17.3)")
print("  • Predictive Optimization enabled (recommended)")
print("  • Unity Catalog managed table ✓\n")

spark.sql(f"""
  ALTER TABLE {table_name}
  CLUSTER BY AUTO
""")

print("✓ Automatic liquid clustering enabled!")

# COMMAND ----------

# DBTITLE 1,Verify automatic clustering is enabled
# Verify that automatic clustering is now active
print("=== Automatic Clustering Configuration ===")
auto_config = spark.sql(f"DESCRIBE DETAIL {table_name}")
display(auto_config.select(
    "name",
    "clusteringColumns",
    "clusterByAuto"
))

print("\n✓ clusterByAuto is now TRUE!")
print("\nWhat happens next?")
print("  • Predictive optimization analyzes query patterns")
print("  • Clustering keys are selected automatically")
print("  • Keys adapt as workload changes")
print("  • Previous manual keys may be retained initially as hints")

# COMMAND ----------

# DBTITLE 1,Run OPTIMIZE FULL for complete reclustering
# OPTIMIZE FULL reclusters ALL data in the table
# Use when enabling clustering for first time or changing keys

print("=== Running OPTIMIZE FULL ===")
print("\nWhat does OPTIMIZE FULL do?")
print("  • Reclusters ALL records in the table")
print("  • Ensures all data reflects current clustering strategy")
print("  • More thorough than regular OPTIMIZE\n")

print("⚠️  Note: For large tables, this may take significant time\n")

import time
start_time = time.time()

optimize_full_result = spark.sql(f"OPTIMIZE {table_name} FULL")
display(optimize_full_result)

end_time = time.time()
print(f"\n✓ OPTIMIZE FULL completed in {end_time - start_time:.2f} seconds")

# COMMAND ----------

# DBTITLE 1,Final table state and comparison
# Show final table configuration
print("=== Final Table Configuration ===")
final_config = spark.sql(f"DESCRIBE DETAIL {table_name}")
display(final_config.select(
    "name",
    "format",
    "numFiles",
    "sizeInBytes",
    "clusteringColumns",
    "clusterByAuto"
))

# Show complete history
print("\n=== Complete Table History ===")
full_history = spark.sql(f"DESCRIBE HISTORY {table_name}")
print(f"Total versions: {full_history.count()}\n")
display(full_history.select(
    "version",
    "timestamp",
    "operation",
    "operationParameters"
).limit(10))