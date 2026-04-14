# Databricks notebook source
# DBTITLE 1,Exercise Guidelines
# MAGIC %md
# MAGIC # Table Trigger Exercise
# MAGIC
# MAGIC ## Objective
# MAGIC Learn how to create a job that automatically triggers when data is inserted into a Delta table.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 1: Create a Table with Initial Data
# MAGIC
# MAGIC Create a new Delta table in your catalog/schema with some initial data.
# MAGIC
# MAGIC **Example:**
# MAGIC ```sql
# MAGIC CREATE TABLE IF NOT EXISTS <catalog>.<schema>.<your_table_name> (
# MAGIC   id INT,
# MAGIC   name STRING,
# MAGIC   timestamp TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC INSERT INTO <catalog>.<schema>.<your_table_name>
# MAGIC VALUES 
# MAGIC   (1, 'Initial Record', current_timestamp());
# MAGIC ```
# MAGIC
# MAGIC **Important:** Remember your table's fully qualified name: `<catalog>.<schema>.<your_table_name>`
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 2: Create a Job with Table Trigger
# MAGIC
# MAGIC 1. Navigate to **Workflows** in the left sidebar
# MAGIC 2. Click **Create Job**
# MAGIC 3. Configure the job:
# MAGIC    * **Task name:** Give it a descriptive name (e.g., "Process New Data")
# MAGIC    * **Type:** Notebook
# MAGIC    * **Source:** Workspace
# MAGIC    * **Path:** Select the **Notebook_To_Trigger** notebook
# MAGIC    * **Cluster:** Choose or create a cluster
# MAGIC
# MAGIC 4. **Add a Table Trigger:**
# MAGIC    * In the job configuration, find the **Triggers** section
# MAGIC    * Click **Add trigger**
# MAGIC    * Select **Table update**
# MAGIC    * Enter your table name: `<catalog>.<schema>.<your_table_name>`
# MAGIC    * Configure trigger conditions (e.g., trigger on any INSERT/UPDATE)
# MAGIC
# MAGIC 5. Click **Create** to save the job
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 3: Insert a Row to Trigger the Job
# MAGIC
# MAGIC Insert a new row into your table to trigger the job:
# MAGIC
# MAGIC ```sql
# MAGIC INSERT INTO <catalog>.<schema>.<your_table_name>
# MAGIC VALUES 
# MAGIC   (2, 'Trigger Record', current_timestamp());
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 4: Observe the Job Execution
# MAGIC
# MAGIC 1. Go back to **Workflows** in the left sidebar
# MAGIC 2. Find your job in the list
# MAGIC 3. Click on the job name to view details
# MAGIC 4. Check the **Runs** tab to see if a new run was triggered
# MAGIC 5. Click on the run to see execution details and logs
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Expected Outcome
# MAGIC
# MAGIC ✓ Your job should automatically start running after you insert the new row
# MAGIC
# MAGIC ✓ You should see a new run in the job's run history
# MAGIC
# MAGIC ✓ The run should show that it was triggered by a table update
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Tips
# MAGIC
# MAGIC * Table triggers work with Unity Catalog tables only
# MAGIC * Make sure the **Notebook_To_Trigger** notebook exists in your workspace
# MAGIC * You can configure triggers to respond to specific operations (INSERT, UPDATE, DELETE)
# MAGIC * Check job permissions if the trigger doesn't fire
# MAGIC * Table triggers may have a slight delay (typically a few seconds to minutes)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Your Work Below
# MAGIC
# MAGIC Use the cells below to complete the exercise.