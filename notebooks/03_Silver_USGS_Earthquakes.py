# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 🥈 Story 3 (Silver): USGS Earthquakes — Parse, Explode, Dedup & `MERGE INTO`
# MAGIC
# MAGIC - **Source Table:** `workspace.geo_bronze.usgs_earthquakes_raw`
# MAGIC - **Target Table:** `workspace.geo_silver.earthquakes` (`CLUSTER BY (event_date, mag)`)
# MAGIC - **Grain:** 1 row = 1 unique earthquake (`event_id`)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    DoubleType,
    StringType,
    LongType,
    IntegerType,
    ArrayType,
)
from delta.tables import DeltaTable

bronze_df = spark.table("workspace.geo_bronze.usgs_earthquakes_raw")

properties_schema = StructType(
    [
        StructField("mag", DoubleType(), True),
        StructField("place", StringType(), True),
        StructField("time", LongType(), True),
        StructField("updated", LongType(), True),
        StructField("status", StringType(), True),
        StructField("tsunami", IntegerType(), True),
        StructField("alert", StringType(), True),
        StructField("type", StringType(), True),
    ]
)

geometry_schema = StructType(
    [StructField("coordinates", ArrayType(DoubleType()), True)]
)

feature_schema = StructType(
    [
        StructField("id", StringType(), True),
        StructField("properties", properties_schema, True),
        StructField("geometry", geometry_schema, True),
    ]
)

usgs_schema = StructType([StructField("features", ArrayType(feature_schema), True)])

# Step 2B: Parse raw_payload STRING -> STRUCT
parsed_df = bronze_df.withColumn(
    "parsed", F.from_json(F.col("raw_payload"), usgs_schema)
)

exploded_df = parsed_df.select(
    "_batch_id",
    "_ingested_at",
    "_source_file",
    F.explode_outer("parsed.features").alias("feature"),
)

print("Total earthquakes:", exploded_df.count())
exploded_df.show(5, truncate=80)

# COMMAND ----------

flat_df = (
    exploded_df
    .filter(F.col("feature").isNotNull())   # Safety guard: skip any empty chunk rows
    .select(
        F.col("feature.id").alias("event_id"),
        F.col("feature.properties.mag").alias("mag"),
        F.col("feature.properties.place").alias("place"),
        F.col("feature.properties.status").alias("status"),
        F.col("feature.properties.tsunami").alias("tsunami"),
        F.col("feature.properties.alert").alias("alert"),
        F.col("feature.properties.type").alias("event_type"),
        F.col("feature.geometry.coordinates")[0].alias("longitude"),
        F.col("feature.geometry.coordinates")[1].alias("latitude"),
        F.col("feature.geometry.coordinates")[2].alias("depth_km"),
        F.timestamp_millis(F.col("feature.properties.time")).alias("event_time_utc"),
        F.timestamp_millis(F.col("feature.properties.updated")).alias("updated_at_utc"),
        F.to_date(F.timestamp_millis(F.col("feature.properties.time"))).alias("event_date"),
        F.col("_batch_id"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
)

print("Flat rows:", flat_df.count())
display(flat_df.limit(10))

# COMMAND ----------

# De duplication logic

from pyspark.sql.window import Window

# define the window
w_dedup = Window.partitionBy(F.col("event_id")).orderBy(
    F.col("updated_at_utc").desc(), F.col("_ingested_at").desc()
)

ranked_df = flat_df.withColumn("rn", F.row_number().over(w_dedup))

silver_ready_df = ranked_df.filter(F.col("rn") == 1).drop(F.col("rn"))

# COMMAND ----------

target_table = "workspace.geo_silver.earthquakes"

if not spark.catalog.tableExists(target_table):
    silver_ready_df.write.clusterBy("event_date", "mag").saveAsTable(target_table)
    test_df = spark.table(target_table)
else:
    delta_target = DeltaTable.forName(spark, target_table)
    (
        delta_target.alias("target")
        .merge(silver_ready_df.alias("source"), "target.event_id = source.event_id")
        .whenMatchedUpdateAll(condition="source.updated_at_utc > target.updated_at_utc")
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"Merged into {target_table}")
