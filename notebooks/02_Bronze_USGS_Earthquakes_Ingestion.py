# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 🌋 Story 2A (Bronze): USGS Earthquake API Ingestion
# MAGIC
# MAGIC - **Source API:** `https://earthquake.usgs.gov/fdsnws/event/1/query` (`format=geojson`)
# MAGIC - **Target Volume:** `/Volumes/workspace/geo_bronze/raw_landing/usgs/`
# MAGIC - **Target Delta Table:** `workspace.geo_bronze.usgs_earthquakes_raw` *(Append-Only)*
# MAGIC - **Ingestion Pattern:** Date-windowed chunks (staying safely under USGS's 20,000-event cap) + retry/timeout handling + rolling overlap for late revisions.

# COMMAND ----------

import os, time, uuid, requests
from datetime import date, timedelta

url = "https://earthquake.usgs.gov/fdsnws/event/1/query"
run_id = str(uuid.uuid4())
end_dt = date.today()
table_name = "workspace.geo_bronze.usgs_earthquakes_raw"

if spark.catalog.tableExists(table_name):
    max_dt = spark.sql(f"SELECT MAX(_ingested_date) AS max_dt FROM {table_name}").collect()[0]["max_dt"]
else:
    max_dt = None

if max_dt is not None:
    cur_dt = max_dt - timedelta(days=2)
    print(f"🔄 Incremental run starting from: {cur_dt}")
else:
    cur_dt = end_dt - timedelta(days=90)
    print(f"🆕 Initial 90-day backfill starting from: {cur_dt}")

# Create a dedicated batch folder inside your UC Volume
landing_dir = f"/Volumes/workspace/geo_bronze/raw_landing/usgs/batch_{run_id}"
os.makedirs(landing_dir, exist_ok=True)

chunk_num = 1

while cur_dt < end_dt:
    nxt_dt = min(cur_dt + timedelta(days=15), end_dt)
    query_params = {
        "format": "geojson",
        "starttime": str(cur_dt),
        "endtime": str(nxt_dt),
        "minmagnitude": "2.5",
    }

    # Safe Retry Loop (up to 3 attempts)
    resp = None
    for attempt in range(3):
        r = requests.get(url, params=query_params, timeout=30)
        if r.status_code == 200:
            resp = r
            break
        time.sleep(2 ** attempt)

    if resp is None:
        raise RuntimeError(f"API failed for {cur_dt} -> {nxt_dt}")

    # Save untouched raw JSON straight to the UC Volume
    file_path = f"{landing_dir}/chunk_{chunk_num}_{cur_dt}_to_{nxt_dt}.json"
    with open(file_path, "w") as f:
        f.write(resp.text)

    print(f"✅ Saved chunk {chunk_num}: {file_path}")
    chunk_num += 1
    cur_dt = nxt_dt
    time.sleep(0.5)

print("\n📂 Files in Volume:", os.listdir(landing_dir))

# COMMAND ----------

# Reading the json files stored in the volume
raw_usgs_df = (
    spark.read
    .text(landing_dir, wholetext=True)
    .withColumnRenamed("value", "raw_payload")
)

print("Files read:", raw_usgs_df.count())
raw_usgs_df.show(6, truncate=80)

# COMMAND ----------

from pyspark.sql import functions as F

bronze_usgs_df = (
    raw_usgs_df.withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_batch_id", F.lit(run_id))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_ingested_date", F.current_date())
    .withColumn("_source_api", F.lit("usgs_earthquakes"))
)

bronze_usgs_df.select(
    "_source_file", "_batch_id", "_ingested_at", "_ingested_date", "_source_api"
).show(6, truncate=False)

# COMMAND ----------

# Saving the df into the bronze table

bronze_usgs_df.write.format("delta").mode("append").saveAsTable("workspace.geo_bronze.usgs_earthquakes_raw")

print("Bronze rows:", spark.table("workspace.geo_bronze.usgs_earthquakes_raw").count())
spark.table("workspace.geo_bronze.usgs_earthquakes_raw").select(
    "_source_file", "_batch_id", "_ingested_at", "_source_api"
).show(6, truncate=False)

# COMMAND ----------

bronze_df = spark.table("workspace.geo_bronze.usgs_earthquakes_raw")
bronze_df.show()
