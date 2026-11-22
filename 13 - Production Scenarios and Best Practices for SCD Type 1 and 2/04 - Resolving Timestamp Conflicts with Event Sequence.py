# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 - Resolving Timestamp Conflicts with Event Sequence
# MAGIC
# MAGIC Notebook 03 rejected two D006 rows that shared one `updated_at` but
# MAGIC disagreed on `home_zone_id`. This notebook adds a source
# MAGIC `event_sequence` so the later change is known, then applies SCD Type 1
# MAGIC and Type 2.
# MAGIC
# MAGIC ## Learning objectives
# MAGIC
# MAGIC - Use source `event_sequence` with `updated_at` to order same-timestamp
# MAGIC   changes.
# MAGIC - Apply the latest sequenced change to SCD Type 1.
# MAGIC - Keep one Type 2 version per timestamp when several source events share
# MAGIC   that time.
# MAGIC - Verify the targets and confirm a safe rerun.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC Session time zone is UTC. Running this notebook recreates the lab tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- updated_at and the Type 2 effective timestamps are UTC
# MAGIC SET TIME ZONE 'UTC'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the target tables
# MAGIC
# MAGIC Drop and recreate only the two `_m13` lab tables, then seed one current
# MAGIC D006 row in each.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd1_m13;
# MAGIC DROP TABLE IF EXISTS rideshare_dev.processed.dim_driver_scd2_m13;
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd1_m13 (
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE TABLE rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   -- surrogate key: one value per version (driver_id repeats)
# MAGIC   driver_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   driver_id STRING,
# MAGIC   home_zone_id INT,
# MAGIC   updated_at TIMESTAMP,
# MAGIC   -- valid from the start up to, not including, the end (same-day versions keep the time)
# MAGIC   effective_start_ts TIMESTAMP,
# MAGIC   effective_end_ts TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC );
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd1_m13 (
# MAGIC   driver_id, home_zone_id, updated_at
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00'
# MAGIC );
# MAGIC
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC ) VALUES (
# MAGIC   'D006', 19, TIMESTAMP '2026-02-12 09:00:00',
# MAGIC   TIMESTAMP '2026-02-12 09:00:00', NULL, true
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd2_m13

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incoming Batch
# MAGIC
# MAGIC Same two D006 rows as Notebook 03, plus a source `event_sequence`. For this
# MAGIC lab, a higher sequence means a later change. The values are sample source
# MAGIC metadata, not Spark-generated ranks.

# COMMAND ----------

from pyspark.sql import functions as F

incoming_schema = (
    "driver_id STRING, home_zone_id INT, updated_at STRING, event_sequence LONG"
)

incoming_df = (
    spark.createDataFrame(  # noqa: F821
        [
            ("D006", 17, "2026-03-05 12:00:00", 105),
            ("D006", 10, "2026-03-05 12:00:00", 106),
        ],
        schema=incoming_schema,
    )
    .withColumn("updated_at", F.to_timestamp("updated_at"))
)

incoming_df.createOrReplaceTempView("incoming_batch")

display(incoming_df.orderBy("event_sequence"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate source ordering metadata
# MAGIC
# MAGIC Reject the batch if `event_sequence` is NULL, or if the same driver,
# MAGIC `updated_at`, and `event_sequence` disagree on `home_zone_id`.

# COMMAND ----------

null_sequence_df = incoming_df.filter(F.col("event_sequence").isNull())
if null_sequence_df.count() > 0:
    # Expected: ValueError
    raise ValueError(
        "event_sequence is NULL for one or more rows. "
        "Rejecting the batch; do not update SCD tables."
    )

duplicate_sequence_df = (
    incoming_df.groupBy("driver_id", "updated_at", "event_sequence")
    .agg(F.sort_array(F.collect_set("home_zone_id")).alias("home_zone_ids"))
    .filter(F.size("home_zone_ids") > 1)
    .orderBy("driver_id", "updated_at", "event_sequence")
)

if duplicate_sequence_df.count() > 0:
    conflict = duplicate_sequence_df.first()
    # Expected: ValueError
    raise ValueError(
        "Conflicting home_zone_id values for "
        f"driver_id={conflict['driver_id']} at "
        f"updated_at={conflict['updated_at']} with "
        f"event_sequence={conflict['event_sequence']}: "
        f"{conflict['home_zone_ids']}. "
        "Rejecting the batch; do not update SCD tables."
    )

print("Source ordering metadata is usable for this batch.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Order events and select the latest for Type 1
# MAGIC
# MAGIC Order by `updated_at`, then `event_sequence`. Sequence 106 is later than
# MAGIC 105, so zone 10 is the latest home zone. That order comes from the source
# MAGIC sequence, not from Spark's handling of equal timestamps.

# COMMAND ----------

from pyspark.sql.window import Window

order_window = Window.partitionBy("driver_id").orderBy(
    F.col("updated_at").desc(),
    F.col("event_sequence").desc(),
)

ranked_df = incoming_df.withColumn("rn", F.row_number().over(order_window))

display(ranked_df.orderBy("rn"))  # noqa: F821

# COMMAND ----------

latest_df = (
    ranked_df.filter(F.col("rn") == 1)
    .select("driver_id", "home_zone_id", "updated_at")
)

latest_df.createOrReplaceTempView("latest_batch")

display(latest_df)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 1 — `MERGE` with `latest_batch`
# MAGIC
# MAGIC Type 1 keeps only the latest state. `event_sequence` decides which of the
# MAGIC same-timestamp rows is latest, so one D006 row enters the `MERGE`.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd1_m13 AS t
# MAGIC USING latest_batch AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC -- existing driver with a newer change: overwrite the values
# MAGIC -- (an older or repeated change is skipped)
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
# MAGIC   t.home_zone_id = s.home_zone_id,
# MAGIC   t.updated_at = s.updated_at
# MAGIC -- new driver: insert
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, home_zone_id, updated_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 — one version per timestamp
# MAGIC
# MAGIC Sequence says zone 17 came before zone 10, but both share
# MAGIC `updated_at = 2026-03-05 12:00:00`. The Type 2 table stores validity with
# MAGIC timestamps only, so this notebook keeps the final sequenced state for
# MAGIC that timestamp: close zone 19 at 12:00 and insert zone 10 starting at
# MAGIC 12:00. Zone 17 stays in the incoming source data and is not written as a
# MAGIC zero-duration Type 2 version.
# MAGIC
# MAGIC That is a history-modeling choice for this TIMESTAMP schema. Keeping every
# MAGIC intermediate source event as its own ordered version would need an
# MAGIC ordering-aware history model, not invented millisecond offsets.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW resolved_versions AS
# MAGIC SELECT
# MAGIC   driver_id,
# MAGIC   home_zone_id,
# MAGIC   updated_at,
# MAGIC   updated_at AS effective_start_ts,
# MAGIC   CAST(NULL AS TIMESTAMP) AS effective_end_ts,
# MAGIC   true AS is_current
# MAGIC FROM latest_batch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM resolved_versions

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — close with `latest_batch`

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING latest_batch AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC   s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC ) THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.updated_at,
# MAGIC   t.is_current = false

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 — insert `resolved_versions`

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC   s.effective_start_ts, s.effective_end_ts, s.is_current
# MAGIC FROM resolved_versions AS s
# MAGIC WHERE NOT EXISTS (
# MAGIC   SELECT 1 FROM rideshare_dev.processed.dim_driver_scd2_m13 AS d
# MAGIC   WHERE d.driver_id = s.driver_id
# MAGIC     AND (d.is_current OR d.updated_at >= s.updated_at)
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify results

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM rideshare_dev.processed.dim_driver_scd1_m13

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM rideshare_dev.processed.dim_driver_scd2_m13
# MAGIC ORDER BY driver_id, effective_start_ts

# COMMAND ----------

type1_df = spark.table(  # noqa: F821
    "rideshare_dev.processed.dim_driver_scd1_m13"
)
assert type1_df.count() == 1
type1_row = type1_df.first()
assert type1_row["driver_id"] == "D006"
assert type1_row["home_zone_id"] == 10
assert str(type1_row["updated_at"]) == "2026-03-05 12:00:00"

type2_df = spark.table(  # noqa: F821
    "rideshare_dev.processed.dim_driver_scd2_m13"
).orderBy("effective_start_ts")
assert type2_df.count() == 2
assert type2_df.filter(F.col("is_current")).count() == 1

type2_rows = type2_df.collect()
assert type2_rows[0]["home_zone_id"] == 19
assert type2_rows[0]["is_current"] is False
assert str(type2_rows[0]["effective_end_ts"]) == "2026-03-05 12:00:00"
assert type2_rows[1]["home_zone_id"] == 10
assert type2_rows[1]["is_current"] is True
assert type2_rows[1]["effective_end_ts"] is None
assert type2_rows[0]["effective_start_ts"] < type2_rows[0]["effective_end_ts"]
assert type2_rows[1]["effective_start_ts"] == type2_rows[0]["effective_end_ts"]

print("Type 1 and Type 2 verification passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rerun check
# MAGIC
# MAGIC Run the same Type 1 `MERGE`, Type 2 close `MERGE`, and Type 2 insert again
# MAGIC without recreating the tables. Each should change **0** rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd1_m13 AS t
# MAGIC USING latest_batch AS s
# MAGIC ON t.driver_id = s.driver_id
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
# MAGIC   t.home_zone_id = s.home_zone_id,
# MAGIC   t.updated_at = s.updated_at
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   driver_id, home_zone_id, updated_at
# MAGIC ) VALUES (
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO rideshare_dev.processed.dim_driver_scd2_m13 AS t
# MAGIC USING latest_batch AS s
# MAGIC ON t.driver_id = s.driver_id AND t.is_current
# MAGIC WHEN MATCHED AND s.updated_at > t.updated_at AND (
# MAGIC   s.home_zone_id IS DISTINCT FROM t.home_zone_id
# MAGIC ) THEN UPDATE SET
# MAGIC   t.effective_end_ts = s.updated_at,
# MAGIC   t.is_current = false

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO rideshare_dev.processed.dim_driver_scd2_m13 (
# MAGIC   driver_id, home_zone_id, updated_at,
# MAGIC   effective_start_ts, effective_end_ts, is_current
# MAGIC )
# MAGIC SELECT
# MAGIC   s.driver_id, s.home_zone_id, s.updated_at,
# MAGIC   s.effective_start_ts, s.effective_end_ts, s.is_current
# MAGIC FROM resolved_versions AS s
# MAGIC WHERE NOT EXISTS (
# MAGIC   SELECT 1 FROM rideshare_dev.processed.dim_driver_scd2_m13 AS d
# MAGIC   WHERE d.driver_id = s.driver_id
# MAGIC     AND (d.is_current OR d.updated_at >= s.updated_at)
# MAGIC )

# COMMAND ----------

type1_rerun_df = spark.table(  # noqa: F821
    "rideshare_dev.processed.dim_driver_scd1_m13"
)
assert type1_rerun_df.count() == 1
assert type1_rerun_df.first()["home_zone_id"] == 10

type2_rerun_df = spark.table(  # noqa: F821
    "rideshare_dev.processed.dim_driver_scd2_m13"
).orderBy("effective_start_ts")
assert type2_rerun_df.count() == 2
assert type2_rerun_df.filter(F.col("is_current")).count() == 1
assert type2_rerun_df.filter(F.col("home_zone_id") == 10).count() == 1
assert type2_rerun_df.filter(F.col("is_current")).first()["home_zone_id"] == 10

print("Rerun verification passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key Takeaways
# MAGIC
# MAGIC - **Source sequence resolves same-timestamp ties.** Order by `updated_at`,
# MAGIC   then `event_sequence`, when the source guarantees that sequence.
# MAGIC - **Type 1 keeps the latest sequenced state.** One row per driver enters
# MAGIC   the `MERGE`.
# MAGIC - **Type 2 here keeps one version per timestamp.** Intermediate source
# MAGIC   events at that same time are not written as zero-duration versions.
