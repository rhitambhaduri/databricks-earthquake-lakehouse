# Databricks notebook source
# MAGIC %md
# MAGIC # 🌋 Story 2A (Bronze): USGS Earthquake API Ingestion
# MAGIC
# MAGIC - **Source API:** `https://earthquake.usgs.gov/fdsnws/event/1/query` (`format=geojson`)
# MAGIC - **Target Volume:** `/Volumes/workspace/geo_bronze/raw_landing/usgs/`
# MAGIC - **Target Delta Table:** `workspace.geo_bronze.usgs_earthquakes_raw` *(Append-Only)*
# MAGIC - **Ingestion Pattern:** Date-windowed chunks (staying safely under USGS's 20,000-event cap) + retry/timeout handling + rolling overlap for late revisions.

# COMMAND ----------

# TODO: POC Smoke Test & Chunked Ingestion (We will design and build this step-by-step tomorrow!)
