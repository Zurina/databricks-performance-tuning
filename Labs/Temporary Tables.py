# Databricks notebook source
# DBTITLE 1,Introduction
# MAGIC %md
# MAGIC %undefined
# MAGIC # Temporary Tables in Databricks SQL
# MAGIC
# MAGIC **Status:** Public Preview | **Requires:** SQL Warehouse compute & Shared Clusters (NO SINGLE USER CLUSTERS)
# MAGIC
# MAGIC USE THE CLUSTER CALLED: "**Share Compute Cluster**".
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC Temporary tables store data for the duration of a Databricks session. Use them to materialize intermediate results without creating permanent tables in your catalog.
# MAGIC
# MAGIC **When to use:**
# MAGIC * Store short-lived intermediate data during analysis
# MAGIC * Reuse query results across multiple operations in the same session
# MAGIC * Work with table-like interface without catalog or schema permissions
# MAGIC
# MAGIC **Use permanent tables instead if:**
# MAGIC * Data needs to persist beyond the current session
# MAGIC * Data must be shared with other users or jobs

# COMMAND ----------

# DBTITLE 1,Sample data
# MAGIC %sql
# MAGIC -- Sample data we'll use for examples
# MAGIC SELECT character_name, house, owls_score, graduation_year
# MAGIC FROM databricks_performance_tuning.harry_potter.harry_potter_characters
# MAGIC LIMIT 5;

# COMMAND ----------

# DBTITLE 1,Create Temporary Tables
# MAGIC %md
# MAGIC %undefined
# MAGIC ## Create Temporary Tables
# MAGIC
# MAGIC Use `CREATE TEMPORARY TABLE` or `CREATE TEMP TABLE` syntax.
# MAGIC
# MAGIC **Important:**
# MAGIC * `CREATE OR REPLACE TEMP TABLE` not supported - use `DROP TEMPORARY TABLE IF EXISTS` first
# MAGIC * Don't specify `USING` clause - Delta format is default

# COMMAND ----------

# DBTITLE 1,Create examples
# MAGIC %sql
# MAGIC DROP TEMPORARY TABLE IF EXISTS temp_students;
# MAGIC DROP TEMPORARY TABLE IF EXISTS temp_graduates;
# MAGIC
# MAGIC -- Example 1: Empty table with schema
# MAGIC CREATE TEMPORARY TABLE temp_students (
# MAGIC   id INT,
# MAGIC   name STRING,
# MAGIC   house STRING,
# MAGIC   score INT
# MAGIC );
# MAGIC
# MAGIC -- Example 2: Table from query results
# MAGIC CREATE TEMP TABLE temp_graduates AS
# MAGIC   SELECT character_name, house, owls_score
# MAGIC   FROM databricks_performance_tuning.harry_potter.harry_potter_characters
# MAGIC   WHERE graduation_year >= 1995 AND owls_score IS NOT NULL;
# MAGIC
# MAGIC SELECT COUNT(*) as count FROM temp_graduates;

# COMMAND ----------

# DBTITLE 1,Query Temporary Tables
# MAGIC %md
# MAGIC %undefined
# MAGIC ## Query Temporary Tables
# MAGIC
# MAGIC Reference temporary tables using a **single-part name** (no catalog or schema).
# MAGIC
# MAGIC **Name resolution order:**
# MAGIC 1. Temporary tables in current session
# MAGIC 2. Permanent tables in current schema
# MAGIC
# MAGIC If a temp table has the same name as a permanent table, the temp table takes precedence. Use fully qualified names to reference the permanent table.

# COMMAND ----------

# DBTITLE 1,Query examples
# MAGIC %sql
# MAGIC -- Query a temporary table
# MAGIC SELECT * FROM temp_graduates
# MAGIC ORDER BY owls_score DESC
# MAGIC LIMIT 5;
# MAGIC
# MAGIC -- Join with permanent table
# MAGIC SELECT t.character_name, t.owls_score, p.quidditch_position
# MAGIC FROM temp_graduates t
# MAGIC INNER JOIN databricks_performance_tuning.harry_potter.harry_potter_characters p
# MAGIC   ON t.character_name = p.character_name
# MAGIC WHERE p.quidditch_position IS NOT NULL
# MAGIC LIMIT 5;

# COMMAND ----------

# DBTITLE 1,Modify Temporary Tables
# MAGIC %md
# MAGIC %undefined
# MAGIC ## Modify Temporary Tables
# MAGIC
# MAGIC Supports INSERT, UPDATE, and MERGE operations.
# MAGIC
# MAGIC **Note:** `DELETE FROM` not yet supported - use `MERGE INTO` with filtering or recreate the table instead.

# COMMAND ----------

# DBTITLE 1,Modify examples
# MAGIC %sql
# MAGIC -- INSERT
# MAGIC INSERT INTO temp_students VALUES (101, 'Luna Lovegood', 'Ravenclaw', 9);
# MAGIC
# MAGIC -- UPDATE
# MAGIC UPDATE temp_students SET score = score + 1 WHERE name = 'Luna Lovegood';
# MAGIC
# MAGIC -- MERGE
# MAGIC MERGE INTO temp_students target
# MAGIC USING (
# MAGIC     SELECT character_id as id, character_name as name, house, owls_score as score
# MAGIC     FROM databricks_performance_tuning.harry_potter.harry_potter_characters
# MAGIC     WHERE house = 'Gryffindor' AND owls_score >= 8
# MAGIC     LIMIT 3
# MAGIC ) source
# MAGIC ON target.id = source.id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC
# MAGIC SELECT * FROM temp_students;

# COMMAND ----------

# DBTITLE 1,Drop and Lifecycle
# MAGIC %md
# MAGIC %undefined
# MAGIC ## Drop Temporary Tables
# MAGIC
# MAGIC Databricks automatically drops temp tables when your session ends, but you can drop them explicitly:
# MAGIC
# MAGIC ```sql
# MAGIC DROP TEMP TABLE temp_students;
# MAGIC DROP TEMP TABLE IF EXISTS temp_graduates;
# MAGIC ```
# MAGIC
# MAGIC ## Lifecycle
# MAGIC
# MAGIC * **Lifetime:** Session duration, max 7 days
# MAGIC * **Storage:** Persists in cloud storage (Delta format)
# MAGIC * **Cleanup:** Automatic when session ends or after 7 days
# MAGIC * **Privileges:** No catalog permissions needed
# MAGIC * **Isolation:** Session-level, not visible to other users
# MAGIC
# MAGIC ## Limitations
# MAGIC
# MAGIC * No `ALTER TABLE`, cloning, or time travel
# MAGIC * No streaming queries
# MAGIC * SQL APIs only (no DataFrame APIs)
# MAGIC * Single user per notebook session