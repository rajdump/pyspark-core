# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 04 - SQL Expressions in DataFrame Code
# MAGIC
# MAGIC Express the same column logic as SQL strings inside DataFrame code.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Use `F.expr` and `selectExpr`, including SQL `CASE WHEN`
# MAGIC - Recognize misspelled-column `AnalysisException` across styles
# MAGIC - Distinguish Python `SyntaxError` from Spark SQL parse errors and choose a
# MAGIC   consistent style

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup DataFrame for SQL expression examples
# MAGIC
# MAGIC Notebook 03 built derived columns with the Column API — `F.col`,
# MAGIC `F.when`, `F.lit`, and related helpers. The same calculations can be
# MAGIC written as **SQL expression strings** inside DataFrame methods (`F.expr`,
# MAGIC `selectExpr`). For example, a distance band you built with `F.when` can
# MAGIC be expressed as SQL `CASE WHEN`.
# MAGIC
# MAGIC Create one small DataFrame to reuse across every example. SQL strings
# MAGIC here still start from a Python DataFrame variable — this notebook does
# MAGIC not use `%sql` cells or temporary views (those come in notebook 06).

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
# MAGIC Confirm the sample rows before SQL expression examples — the same habit
# MAGIC as inspection in the previous notebook.

# COMMAND ----------

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build a Column with `F.expr`
# MAGIC
# MAGIC **`F.expr(sql_text)`** parses a SQL expression string and returns a
# MAGIC **Column** — not a DataFrame.
# MAGIC
# MAGIC **Business question:** Dispatch review needs average trip speed in miles
# MAGIC per hour.
# MAGIC
# MAGIC Store the SQL in a variable, then reuse that one definition later in this
# MAGIC notebook — no copies that can drift apart in a pipeline.

# COMMAND ----------

mph_sql = "round(trip_distance_miles / (ride_duration_mins / 60.0), 1) AS mph"

df.select(
    "trip_id",
    F.expr(mph_sql),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply several SQL strings with `selectExpr`
# MAGIC
# MAGIC **`selectExpr(*sql_strings)`** applies one or more SQL expression strings
# MAGIC and returns a new DataFrame. Each string can pass through an existing
# MAGIC column or define a calculated column with `AS`.
# MAGIC
# MAGIC The next example keeps `trip_id`, uppercases `service_type`, and reuses
# MAGIC `mph_sql`. The previous section passed `mph_sql` to `F.expr` inside
# MAGIC `select`; here the same string goes directly to `selectExpr`.

# COMMAND ----------

df.selectExpr(
    "trip_id",
    "upper(service_type) AS service_type_upper",
    mph_sql,
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conditional logic with SQL `CASE WHEN`
# MAGIC
# MAGIC **Business question:** Trip reporting needs the same distance-band labels
# MAGIC from notebook 03 — `short`, `medium`, and `long`.
# MAGIC
# MAGIC Notebook 03 used `F.when` / `otherwise`. Here, the same thresholds appear
# MAGIC as SQL `CASE WHEN`. Both forms are common in production pipelines.

# COMMAND ----------

distance_band_sql = """
CASE
    WHEN trip_distance_miles < 5 THEN 'short'
    WHEN trip_distance_miles <= 15 THEN 'medium'
    ELSE 'long'
END
"""

labelled = df.withColumn("distance_band", F.expr(distance_band_sql))
labelled.select("trip_id", "trip_distance_miles", "distance_band").show()

# COMMAND ----------

# MAGIC %md
# MAGIC **`selectExpr`** can apply the same `CASE` and name the output column in
# MAGIC one step with `AS distance_band`.

# COMMAND ----------

labelled_with_select_expr = df.selectExpr(
    "trip_id",
    "trip_distance_miles",
    distance_band_sql + " AS distance_band",
)

labelled_with_select_expr.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reuse SQL expressions in an operations summary
# MAGIC
# MAGIC **Business question:** A published trip summary needs formatted service
# MAGIC names, average speed, and a distance band.
# MAGIC
# MAGIC Reuse `distance_band_sql` with `F.expr` / `withColumn` and `mph_sql` with
# MAGIC `selectExpr` in one chain.

# COMMAND ----------

operations_summary = df.withColumn("distance_band", F.expr(distance_band_sql)).selectExpr(
    "trip_id",
    "upper(service_type) AS service_type_upper",
    mph_sql,
    "distance_band",
)

operations_summary.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC Recap this notebook's SQL-in-DataFrame path:
# MAGIC
# MAGIC - **`F.expr`** — SQL string → Column; use inside `select`, `withColumn`, etc.
# MAGIC - **`selectExpr`** — SQL strings → new DataFrame in one call
# MAGIC - **`CASE WHEN`** — conditional columns in SQL (parallel to `F.when`)
# MAGIC - **`AnalysisException`** — unresolved column names in either style
# MAGIC - **`SyntaxError` vs `ParseException`** — Python cell errors vs bad SQL
# MAGIC   strings at Spark parse time
# MAGIC - **Reuse named SQL strings**; choose SQL or Column style for clarity
# MAGIC
# MAGIC Next up: `05 - Filtering Rows` — keep only the rows you need with row
# MAGIC conditions (Column operators and SQL predicate strings).