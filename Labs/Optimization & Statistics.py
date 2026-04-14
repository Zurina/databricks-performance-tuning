# Databricks notebook source
# DBTITLE 1,Generate unique table suffix
import random
import string

# Generate a random suffix for the table name
table_suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=8))
table_name = f"databricks_performance_tuning.harry_potter.po_{table_suffix}"

print(f"Creating table: {table_name}")

# COMMAND ----------

# DBTITLE 1,Create filtered table from Harry Potter data
# Create a new table with filtered data from the Harry Potter characters table
# Filter: Only Gryffindor students who are in Dumbledore's Army
spark.sql(f"""
  CREATE TABLE {table_name}
  USING DELTA
  AS
  SELECT *
  FROM databricks_performance_tuning.harry_potter.harry_potter_characters
  WHERE house = 'Gryffindor' 
    AND is_dumbledores_army = true
""")

print(f"Table {table_name} created successfully!")

# Display initial row count
initial_count = spark.table(table_name).count()
print(f"Initial row count: {initial_count}")

# COMMAND ----------

# DBTITLE 1,Insert rows 10 times to create versions
# Insert additional rows 10 times to create multiple versions of the Delta table and thereby creating a lot of small files
for i in range(1, 11):
    spark.sql(f"""
      INSERT INTO {table_name}
      SELECT 
        character_id + {i * 10000000} as character_id,
        CONCAT('Copy_', character_name, '_{i}') as character_name,
        house,
        year_of_birth,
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
        graduation_year,
        animagus_form,
        boggart,
        favorite_professor,
        number_of_detentions,
        galleons,
        favorite_candy,
        hogsmeade_visits
      FROM {table_name}
      WHERE character_id < 5000000
      LIMIT 100
    """)
    print(f"Insert iteration {i} completed")

print("\nAll inserts completed!")
final_count = spark.table(table_name).count()
print(f"Final row count: {final_count}")

# COMMAND ----------

# DBTITLE 1,Display Delta table version history
# Show the version history of the Delta table
history_df = spark.sql(f"DESCRIBE HISTORY {table_name}")

print(f"\n=== Delta Table Version History for {table_name} ===")
print(f"Total versions: {history_df.count()}\n")

# Display the history with key columns
display(history_df.select(
    "version", 
    "timestamp", 
    "operation", 
    "operationParameters",
    "operationMetrics"
))

# COMMAND ----------

# DBTITLE 1,Check table statistics before optimization
# Check current table details and file statistics
detail_df = spark.sql(f"DESCRIBE DETAIL {table_name}")

print("=== Table Details Before Optimization ===")
display(detail_df.select(
    "format",
    "numFiles",
    "sizeInBytes",
    "properties"
))

# Show file sizes distribution
print("\n=== File Size Distribution ===")
file_stats = spark.sql(f"""
  SELECT 
    COUNT(*) as file_count,
    ROUND(AVG(size) / 1024 / 1024, 2) as avg_size_mb,
    ROUND(MIN(size) / 1024 / 1024, 2) as min_size_mb,
    ROUND(MAX(size) / 1024 / 1024, 2) as max_size_mb
  FROM (SELECT _metadata.file_path as file, COUNT(*) as rows, SUM(LENGTH(character_name)) as size
        FROM {table_name}
        GROUP BY file)
""")
display(file_stats)

# COMMAND ----------

# DBTITLE 1,OPTIMIZE - Compact small files
# OPTIMIZE compacts small files into larger ones for better read performance
# This reduces the number of files and improves query performance

print("=== Running OPTIMIZE ===")
print("Purpose: Compact small files into larger files to improve read performance")
print("Benefit: Reduces file overhead and improves scan efficiency\n")

optimize_result = spark.sql(f"OPTIMIZE {table_name}")
display(optimize_result)

print("\n✓ OPTIMIZE completed!")

# COMMAND ----------

# DBTITLE 1,Check table statistics after OPTIMIZE
# Check table details after optimization
detail_after_optimize = spark.sql(f"DESCRIBE DETAIL {table_name}")

print("=== Table Details After OPTIMIZE ===")
display(detail_after_optimize.select(
    "format",
    "numFiles",
    "sizeInBytes"
))

print("\nNotice: The number of files has been reduced!")

# COMMAND ----------

# DBTITLE 1,ANALYZE TABLE - Collect statistics
# ANALYZE TABLE collects statistics about the table and columns
# This helps the query optimizer make better decisions

print("=== Running ANALYZE TABLE ===")
print("Purpose: Collect table and column statistics for query optimization")
print("Benefit: Enables cost-based optimizer to choose better query plans\n")

# Compute statistics for all columns
spark.sql(f"ANALYZE TABLE {table_name} COMPUTE STATISTICS FOR ALL COLUMNS")

print("✓ ANALYZE TABLE completed!")
print("\nStatistics collected for all columns")

# COMMAND ----------

# DBTITLE 1,View collected statistics
# Show the collected statistics
print("=== Table Statistics ===")
table_stats = spark.sql(f"DESCRIBE EXTENDED {table_name}")
display(table_stats.filter("col_name LIKE '%Statistics%' OR col_name LIKE '%numFiles%' OR col_name LIKE '%sizeInBytes%'"))

# Show column statistics for a few key columns
print("\n=== Column Statistics (Sample) ===")
for col in ['house', 'owls_score', 'year_of_birth']:
    print(f"\nStatistics for column: {col}")
    col_stats = spark.sql(f"DESCRIBE EXTENDED {table_name} {col}")
    display(col_stats)

# COMMAND ----------

# DBTITLE 1,VACUUM - Remove old files
# VACUUM removes old data files that are no longer referenced
# By default, it keeps files from the last 7 days for time travel
# This will FAIL -> move to next cell for further explanation

print("=== Running VACUUM ===")
print("Purpose: Remove old data files no longer needed (beyond retention period)")
print("Benefit: Reduces storage costs by cleaning up obsolete files")
print("Default retention: 7 days (168 hours)\n")

# First, let's see what would be deleted (DRY RUN)
print("Performing DRY RUN first...")
vacuum_dry_run = spark.sql(f"VACUUM {table_name} RETAIN 0 HOURS")

display(vacuum_dry_run)

print("\n⚠️  Note: Actual VACUUM requires setting spark.databricks.delta.retentionDurationCheck.enabled = false for retention < 7 days")

# COMMAND ----------

# DBTITLE 1,Execute VACUUM (with safety override)
# To vacuum files immediately (for demo purposes), we need to:
# 1. Disable retention duration check
# 2. Set retention to 0 hours

print("=== Executing VACUUM with 0 hour retention ===")
print("⚠️  WARNING: This removes all old files immediately!")
print("In production, use default 7-day retention for time travel capability\n")

# Disable retention check
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# Execute vacuum
vacuum_result = spark.sql(f"VACUUM {table_name} RETAIN 0 HOURS")
display(vacuum_result)

# Re-enable retention check
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")

print("\n✓ VACUUM completed!")

# COMMAND ----------

# DBTITLE 1,Final table details and summary
# Show final table state after all optimizations
print("=== Final Table State ===")
final_detail = spark.sql(f"DESCRIBE DETAIL {table_name}")
display(final_detail.select(
    "name",
    "format",
    "numFiles",
    "sizeInBytes"
))

# Show final version count
final_history = spark.sql(f"DESCRIBE HISTORY {table_name}")
print(f"\nTotal operations performed: {final_history.count()}")

print(f"\n{'='*60}")
print("SUMMARY OF OPTIMIZATION COMMANDS")
print(f"{'='*60}")
print("\n1. OPTIMIZE - Compacts small files into larger ones")
print("   • Reduces file count")
print("   • Improves read performance")
print("   • Reduces metadata overhead")
print("\n2. ANALYZE TABLE - Collects table and column statistics")
print("   • Enables cost-based optimization")
print("   • Improves query planning")
print("   • Helps with join ordering and filter pushdown")
print("\n3. VACUUM - Removes old/unused data files")
print("   • Reduces storage costs")
print("   • Cleans up files from previous versions")
print("   • Maintains time travel capability (default 7 days)")
print(f"\n{'='*60}")