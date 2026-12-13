# Databricks notebook source
# MAGIC %md
# MAGIC # 🌍 Project Earthquake — Story 1: Unity Catalog Setup
# MAGIC Creates our 3 clean schemas (`geo_bronze`, `geo_silver`, `geo_gold`) and 1 raw landing Volume (`raw_landing`) inside the `workspace` catalog.

# COMMAND ----------

# 1. Create the 3 Medallion schemas
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.geo_bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.geo_silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.geo_gold")

# 2. Create the Unity Catalog Volume for raw JSON file landing
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.geo_bronze.raw_landing")

print("✅ Schemas and Volume created!")

# COMMAND ----------

# Verify everything exists cleanly
spark.sql("SHOW SCHEMAS IN workspace LIKE 'geo_*'").show(truncate=False)
spark.sql("SHOW VOLUMES IN workspace.geo_bronze").show(truncate=False)
