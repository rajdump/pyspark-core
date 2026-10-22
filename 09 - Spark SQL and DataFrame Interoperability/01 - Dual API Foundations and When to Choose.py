# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Dual API Foundations and When to Choose
# MAGIC
# MAGIC Query the same table with SQL and with the DataFrame API, and move results between them.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Query a table with `%sql`.
# MAGIC - Load a table with `spark.table()`.
# MAGIC - Run SQL from Python with `spark.sql()`.
# MAGIC - Query a DataFrame with SQL using `createOrReplaceTempView()`.
# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Load `rideshare_dev.processed.trip_enriched` as a DataFrame. Expect 106 rows.

# COMMAND ----------

from pyspark.sql import functions as F

trip_enriched = spark.table("rideshare_dev.processed.trip_enriched")  # noqa: F821

print(f"trip_enriched: {trip_enriched.count()} rows")  # expect 106

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Query a table with `%sql`
# MAGIC
# MAGIC A saved table can be queried directly by its full name, `rideshare_dev.processed.trip_enriched`. You don't need to load a DataFrame first.
# MAGIC
# MAGIC The next two cells list the tables in the schema and show the table's columns.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT trip_id, service_type, tip_amount, pickup_borough
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC LIMIT 5

# COMMAND ----------

# MAGIC %sql
# MAGIC -- List tables in the processed schema
# MAGIC SHOW TABLES IN rideshare_dev.processed

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect columns and data types
# MAGIC DESCRIBE TABLE rideshare_dev.processed.trip_enriched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run the same query with the DataFrame API
# MAGIC
# MAGIC Select the same four columns with `.select()` and `.limit()`. The data is the same; only the syntax changes.

# COMMAND ----------

trip_enriched.select(
    "trip_id",
    "service_type",
    "tip_amount",
    "pickup_borough",
).limit(5).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run SQL from Python with `spark.sql()`
# MAGIC
# MAGIC `%sql` works well when everything stays in SQL. Use `spark.sql()` when you want to write the query in SQL but keep working with the result in Python. It returns a DataFrame.
# MAGIC
# MAGIC This query keeps only trips that have a tip. Expect 104 rows.

# COMMAND ----------

known_tips = spark.sql(  # noqa: F821
    """
    SELECT trip_id, tip_amount, pickup_borough
    FROM rideshare_dev.processed.trip_enriched
    WHERE tip_amount IS NOT NULL
    """
)

print(f"known_tips: {known_tips.count()} rows")  # expect 104
known_tips.limit(5).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Add a column with `CASE WHEN`
# MAGIC
# MAGIC Create a `tip_amount_band` column in SQL. The next section builds the same column in PySpark.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   trip_id,
# MAGIC   tip_amount,
# MAGIC   CASE
# MAGIC     WHEN tip_amount IS NULL THEN 'no_data'
# MAGIC     WHEN tip_amount = 0 THEN 'zero'
# MAGIC     WHEN tip_amount <= 3 THEN 'low'
# MAGIC     WHEN tip_amount <= 6 THEN 'medium'
# MAGIC     ELSE 'high'
# MAGIC   END AS tip_amount_band
# MAGIC FROM rideshare_dev.processed.trip_enriched
# MAGIC ORDER BY tip_amount_band, trip_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Query a DataFrame with SQL
# MAGIC
# MAGIC Build the same column with `F.when()`.
# MAGIC
# MAGIC `%sql` can't see Python variables, so it can't query this DataFrame directly. Register it as a temp view named `trip_tip_band` to give it a name SQL can use.

# COMMAND ----------

trip_tip_band = trip_enriched.withColumn(
    "tip_amount_band",
    F.when(F.col("tip_amount").isNull(), "no_data")
    .when(F.col("tip_amount") == 0, "zero")
    .when(F.col("tip_amount") <= 3, "low")
    .when(F.col("tip_amount") <= 6, "medium")
    .otherwise("high"),
)

trip_tip_band.createOrReplaceTempView("trip_tip_band")
print("Temp view registered: trip_tip_band")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Query the temp view registered from the PySpark DataFrame
# MAGIC SELECT trip_id, tip_amount, tip_amount_band
# MAGIC FROM trip_tip_band
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. When to use each option
# MAGIC
# MAGIC | You want to… | Use |
# MAGIC |---|---|
# MAGIC | Explore a saved table quickly | `%sql` |
# MAGIC | Load a table and continue in Python | `spark.table()` |
# MAGIC | Write SQL but continue in Python | `spark.sql()` |
# MAGIC | Query a DataFrame with SQL | `createOrReplaceTempView()` + `%sql` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - `%sql` queries a saved table by name.
# MAGIC - `spark.table()` loads a table as a DataFrame.
# MAGIC - `spark.sql()` runs SQL and returns a DataFrame.
# MAGIC - `createOrReplaceTempView()` lets SQL query a DataFrame.
# MAGIC
# MAGIC **Next:** `02 - SQL Joins, Aggregations, and Filtering`
