# 🌍 Databricks Earthquake, Weather & Country Risk Lakehouse

An end-to-end **Medallion Lakehouse (API → Bronze → Silver → Gold → Databricks AI/BI)** pipeline built on **Databricks Free Edition (Serverless + Unity Catalog)**, ingesting live public REST APIs to correlate global seismic events with local weather hazards and country population exposure.

---

## 🏗️ Architecture

```text
  External REST APIs (No Auth)
   ├── USGS Earthquake API (GeoJSON)
   ├── Open-Meteo Weather API (Hourly Parallel Arrays)
   └── World Bank Countries API v2 (Nested JSON Reference)
             │
             ▼
  Unity Catalog Volume (/Volumes/workspace/geo_bronze/raw_landing/)
             │
             ▼
  BRONZE (workspace.geo_bronze) — Append-Only Raw + Ingestion Metadata
             │
             ▼
  SILVER (workspace.geo_silver) — Cleaned, Deduped (row_number), MERGE INTO, CLUSTER BY
             │
             ▼
  GOLD   (workspace.geo_gold)   — Anti-Fan-Out Spatial/Temporal Joins, Windows, OPTIMIZE/VACUUM
             │
             ▼
  Databricks AI/BI Dashboard (Serverless Starter Warehouse)
```

---

## 🔌 Data Sources

| Source | Endpoint | Pattern | Key Structures |
| :--- | :--- | :--- | :--- |
| **USGS Earthquakes** | `earthquake.usgs.gov/fdsnws/event/1/query` | Rolling time-windowed pull | `features[]`, epoch-ms `time`/`updated`, `[lon, lat, depth]` |
| **Open-Meteo Weather** | `api.open-meteo.com/v1/forecast` | Multi-city coordinate pull | Parallel arrays (`hourly.time[]`, `temperature_2m[]`, `precipitation[]`) |
| **World Bank Countries** | `api.worldbank.org/v2/country` | Full reference snapshot | 2-element array `[meta, countries[]]`, nested `region`/`incomeLevel` |

---

## 📋 Project Roadmap (User Stories)

- [x] **Story 1:** Unity Catalog Foundation (`workspace.geo_bronze`, `geo_silver`, `geo_gold`, Volume `raw_landing`) & API Smoke Test
- [ ] **Story 2 (Bronze — In Progress):**
  - [x] **2A (USGS Earthquakes — Volume + Delta Table):** 90-day 15-day-chunked ingestion with exponential backoff retries, raw `.json` landing in UC Volume, `wholetext=True` Bronze ingestion, 5 audit columns (`_source_file`, `_batch_id`, `_ingested_at`, `_ingested_date`, `_source_api`), and `CLUSTER BY (_ingested_date)` (`7,193` events across 6 chunks)
  - [ ] **2A+ (Incremental Watermark):** Auto-detect `MAX(_ingested_date)` with 2-day overlap
  - [ ] **2B & 2C:** Open-Meteo Weather & World Bank Countries Bronze ingestion
- [ ] **Story 3 (Silver — Earthquakes):** `from_json`, `explode_outer`, `row_number()` Dedup, `MERGE INTO`, Liquid Clustering (`CLUSTER BY`)
- [ ] **Story 4 (Silver — Weather & Countries):** `arrays_zip` + `explode_outer`, nested `STRUCT` extraction, Quarantine table
- [ ] **Story 5 (Gold — Risk Marts):** Nearest-city anti-fan-out join, `F.broadcast()` vs `SortMergeJoin`, Rolling 7-day Windows & `LAG`, `.explain("formatted")`, `OPTIMIZE` + `VACUUM`
- [ ] **Story 6 (BI & Quality):** Databricks AI/BI Executive Dashboard + SQL Data Quality assertions
- [ ] **Story 7 (Incident Drills):** 2 AM PagerDuty triage & Delta `RESTORE` exercises

---

## 📁 Repository Structure

```text
project_earthquake/
├── README.md
├── .gitignore
└── notebooks/
    ├── 01_Story1_Unity_Catalog_Setup.py
    └── 02_Bronze_USGS_Earthquakes_Ingestion.py
```
