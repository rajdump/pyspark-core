# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Querying DataFrames with SQL
# MAGIC
# MAGIC Query a DataFrame through a session temporary view with `%sql` and
# MAGIC `spark.sql`.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Explain why `%sql` and `spark.sql` cannot see a Python DataFrame variable
# MAGIC - Register a session temporary view with `createOrReplaceTempView`
# MAGIC - Query that view with `%sql` and with `spark.sql`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Notebook 05 kept rows with **`filter`** / **`where`**. To query the same
# MAGIC data with **`%sql`** or **`spark.sql`**, Spark needs a **SQL name** for the
# MAGIC DataFrame — a temporary view — not just a Python variable.
# MAGIC
# MAGIC Create one small DataFrame to reuse across every example. Column names and
# MAGIC types match the `trip` table; file-based reads begin in Module 5.

# COMMAND ----------

from decimal import Decimal

from pyspark.sql import functions as F

rows = [
    (1001, "Standard", 138, Decimal("12.40"), 18),
    (1002, "Shared", 74, Decimal("3.10"), 9),
    (1003, "Premium", 231, Decimal("22.70"), 35),
    (1004, "Standard", 100, Decimal("5.60"), 14),
    (1005, "Shared", 74, Decimal("2.20"), 7),
]

schema_ddl = (
    "trip_id bigint, service_type string, pickup_location_id int, "
    "trip_distance_miles decimal(8,2), ride_duration_mins int"
)

df = spark.createDataFrame(rows, schema_ddl)  # pyright: ignore[reportUndefinedVariable]  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC Confirm the sample rows.

# COMMAND ----------

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Why `%sql` cannot see a Python DataFrame variable
# MAGIC
# MAGIC A **`%sql`** cell (and **`spark.sql(...)`**) resolves **SQL table and view
# MAGIC names** in the Spark catalog — not Python variable names. The Python name
# MAGIC **`df`** is invisible to SQL until you register a view.
# MAGIC
# MAGIC The next cell runs SQL **`FROM df`** before any view exists. Spark looks for a
# MAGIC table or view named **`df`** and raises an error — the same name resolution a
# MAGIC **`%sql`** cell would use.

# COMMAND ----------

try:
    spark.sql("SELECT trip_id FROM df").show()  # noqa: F821
except Exception as e:
    print(f"{type(e).__name__} — SQL has no table or view named df")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register a session temporary view
# MAGIC
# MAGIC **`createOrReplaceTempView(name)`** registers the DataFrame under a SQL name
# MAGIC for this Spark session. It does not copy rows or write a persisted table.
# MAGIC
# MAGIC **Business question:** A SQL dashboard in this notebook needs the trip data
# MAGIC queryable under the name **`trips`**.
# MAGIC
# MAGIC The Python variable stays **`df`**; the SQL name is **`trips`**. Running the
# MAGIC cell again replaces the existing **`trips`** view if you rebuild **`df`**.

# COMMAND ----------

df.createOrReplaceTempView("trips")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query with `%sql`
# MAGIC
# MAGIC **Business question:** A mid-range trip report needs service types and
# MAGIC distances for trips between 3 and 15 miles.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT service_type, trip_distance_miles
# MAGIC FROM trips
# MAGIC WHERE trip_distance_miles BETWEEN 3 AND 15

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query with `spark.sql(...)`
# MAGIC
# MAGIC Use a **`%sql`** cell when the whole cell is SQL. Use **`spark.sql(...)`**
# MAGIC when a Python cell needs to run SQL and keep working in Python afterward.
# MAGIC
# MAGIC **`spark.sql(sql_text)`** returns a **DataFrame**.
# MAGIC
# MAGIC **Business question:** Downstream Python code needs long trips from SQL, then
# MAGIC a further DataFrame filter for Shared service type only.

# COMMAND ----------

long_trips = spark.sql(  # noqa: F821
    "SELECT trip_id, service_type, trip_distance_miles FROM trips WHERE trip_distance_miles > 10"
)

long_trips.filter(F.col("service_type") == "Shared").show()

# COMMAND ----------

# DBTITLE 1,Cell 14
# MAGIC %md
# MAGIC ## Global temporary views (`global_temp`)
# MAGIC
# MAGIC **`createOrReplaceGlobalTempView`** registers a name other notebooks on the
# MAGIC same classic cluster can query as **`global_temp.view_name`**. A session view
# MAGIC stays in this Spark session only.
# MAGIC
# MAGIC Prefer session temp views for new work. Global temp views need **classic**
# MAGIC all-purpose compute — not serverless.

# COMMAND ----------

 df.createOrReplaceGlobalTempView("trips_global")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS trip_count FROM global_temp.trips_global

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Recap this notebook's SQL query path:
# MAGIC
# MAGIC - **`%sql`** / **`spark.sql`** — resolve **view/table names**, not Python
# MAGIC   variables like **`df`**
# MAGIC - **`createOrReplaceTempView`** — register a session SQL name (here,
# MAGIC   **`trips`**) for the same data as **`df`**
# MAGIC - **`%sql`** — run a full SQL cell; **`spark.sql`** — run SQL from Python and
# MAGIC   chain DataFrame methods on the result
# MAGIC
# MAGIC Next up: **Module 3 — Data Cleaning, NULL Semantics, and Type Handling** —
# MAGIC three-valued logic and NULL-safe predicates on hand-built DataFrames,
# MAGIC then messy values, safe casting, and parsing.