# AppsFlyer Raw Pipeline — End-to-End Documentation

**Project:** `project-604d3aec-77bc-4575-876` (GCP, asia-southeast2 / Jakarta)
**Repo:** https://github.com/AlselloDM/af-raw-pipeline
**Last updated:** 2026-06-25

---

## Table of Contents

1. [Architecture Overview — Old vs New](#1-architecture-overview--old-vs-new)
2. [Step-by-Step Flow Comparison](#2-step-by-step-flow-comparison)
3. [BigQuery Queries — Old vs New](#3-bigquery-queries--old-vs-new)
4. [What Changed — Per Feature Area](#4-what-changed--per-feature-area)
5. [Deployment Flow — Old vs New](#5-deployment-flow--old-vs-new)
6. [Billing Breakdown (Current)](#6-billing-breakdown-current)

---

## 1. Architecture Overview — Old vs New

### Old Architecture (v1, May 2026)

```
[GitHub Actions] ──── cron: 30 22 * * * (= 05:30 Jakarta)
       │
       ▼
  main.py --period this_month
       │
       ▼
  AppsFlyer Raw Pull API
  (5 report types per app)
       │
       ▼
  Individual CSV files
  Individual_Raw_AF/{report_type}/*.csv
       │
       ▼
  Combined CSV (date-stamped, accumulates per run)
  Combined_Raw_AF/{report_type}_combined_RAW_YYYY-MM-DD_to_YYYY-MM-DD.csv
       │
       ▼
  GCS: gs://af-data-alsello/
       {report_type}/{report_type}_combined_RAW_{from}_to_{to}.csv
       (new file every run → accumulates: grew to 139 files / ~21 GiB)
       │
       ▼
  BigQuery External Tables (manual, point to latest GCS CSV)
  af.Installs, af.BlockedIns, af.PAI, af.Events, af.PAE
       │
       ▼  [MANUAL — run in BQ console or Scheduled Query]
  refresh_final_tables_rolling.sql
  → DELETE matching dates from _final tables
  → INSERT DISTINCT + app_mapping join
       │
       ▼  [MANUAL — run in BQ console]
  fraud_development_snapshot.sql
  → Insert today's fraud rate row
       │
       ▼
  Looker Studio Dashboard
```

**Key constraints:**
- BQ data freshness depended on a human or a separate BQ Scheduled Query
- GCS grew unbounded (date-stamped files never cleaned up)
- External tables required manual re-pointing if bucket structure changed
- No Docker / Cloud Run — lived entirely in GitHub Actions

---

### New Architecture (Current, June 2026)

```
[Cloud Scheduler] ──── 08:30 Jakarta (+ 13:30 Jakarta noon run)
       │
       ▼
  Cloud Run Job: af-raw-pipeline
  Image: asia-southeast2-docker.pkg.dev/…/af-pipeline/af-raw-pipeline:latest
  Resources: 1 vCPU / 4 GiB RAM  |  timeout: 4h  |  max-retries: 0
  Env from Secret Manager (tokens, bucket names, spreadsheet ID)
       │
       ▼
  main.py --lookback-days 7
       │
       ▼
  [1] Config loaded from Google Sheets (App_Mapping!A:F + Events!A:B)
       │
       ▼
  [2] AppsFlyer Raw Pull API — concurrent downloads (8 workers)
      5 report types × N apps × 1 date range
       │
       ▼
  [3] Per-app CSV files
      Individual_Raw_AF/{report_type}/*.csv
       │
       ▼
  [4] Combined CSV — one fixed file per report type (overwrites each run)
      Combined_Raw_AF/{report_type}_combined_RAW_{from}_to_{to}.csv
       │
       ▼
  [5] GCS upload — fixed blob name (overwrites previous run)
      gs://af-data-alsello/{report_type}/{report_type}_combined_RAW_latest.csv
       │
       ▼  [AUTOMATIC — triggered immediately after each GCS upload]
  [6] BQ Load Job: GCS CSV → af.{report_type}_staging
      - Schema: all-STRING (reads header from GCS, no autodetect)
      - Write disposition: WRITE_TRUNCATE
       │
       ▼  [AUTOMATIC — Python-generated DML query]
  [7] BQ _final refresh per report type:
      a. DELETE FROM _final WHERE DATE(Event_Time) IN (dates from staging)
      b. INSERT DISTINCT … FROM staging LEFT JOIN app_mapping_table
      c. DELETE FROM _final WHERE DATE(Event_Time) < CURRENT_DATE - 90
       │
       ▼  [AUTOMATIC — runs after all 5 report types are refreshed]
  [8] BQ fraud snapshot:
      CREATE TABLE IF NOT EXISTS fraud_development_snapshot
      → DELETE WHERE snapshot_date = CURRENT_DATE
      → INSERT today's row (installs, blocked, PAI, fraud_rate, etc.)
       │
       ▼
  fraud_development_dashboard (BQ View)
       │
       ▼
  Looker Studio Dashboard

─────────────────────────────────────────────────────────
Separate: Aggregate Pipeline (same image, separate job)
─────────────────────────────────────────────────────────
  Cloud Run Job: af-aggregate-pipeline [NOT YET CREATED]
       │
       ▼
  main_aggregate.py --lookback-days 7
       │
       ▼
  AppsFlyer Master API (master_campaign_geo)
       │
       ▼
  GCS: gs://{GCS_AGG_BUCKET}/master_campaign_geo/…_combined_AGG_latest.csv
  [No BQ load for aggregate yet]
```

**Key improvements:**
- BQ is refreshed automatically within minutes of each pipeline run — zero manual steps
- GCS uses fixed-name blobs (`_latest.csv`), keeping storage flat (~5 files, ~50 MB)
- Fraud snapshot updated daily without any human intervention
- Secrets live in Secret Manager, not GitHub Secrets
- Containerized — reproducible environment, no GitHub Actions runner dependency

---

## 2. Step-by-Step Flow Comparison

| Step | Old (v1) | New (Current) |
|------|-----------|----------------|
| **Trigger** | GitHub Actions cron `30 22 * * *` (05:30 Jakarta) | Cloud Scheduler: 08:30 + 13:30 Jakarta → Cloud Run Job |
| **Secrets** | GitHub repository secrets | GCP Secret Manager (accessed by Cloud Run service account) |
| **App config** | Static hardcoded list in `config.py` OR Google Sheets | Google Sheets (`App_Mapping!A:F` + `Events!A:B`) — mandatory in Cloud Run |
| **Date window** | `--period this_month` (whole current month every run) | `--lookback-days 7` (rolling 7-day window) |
| **Download** | Sequential per app per report type | Concurrent: 8 workers via `ThreadPoolExecutor` |
| **Combine** | Pandas streaming by chunks (100k rows) | Same — Pandas streaming (unchanged) |
| **GCS filename** | Date-stamped per run → accumulates | Fixed `_latest.csv` per report type → overwrites |
| **GCS path** | `{report_type}/{report_type}_combined_RAW_{from}_to_{to}.csv` | `{report_type}/{report_type}_combined_RAW_latest.csv` |
| **BQ ingest** | External tables pointing to GCS files (manual setup) | BQ Load Job (Python-triggered, all-STRING schema, WRITE_TRUNCATE) |
| **BQ staging** | None — external tables read GCS directly | `{report_type}_staging` native tables (one per report type) |
| **BQ _final refresh** | Manual: run `refresh_final_tables_rolling.sql` in BQ console | Automatic: Python fires DML after each GCS upload |
| **90-day retention** | Included in manual SQL (added in refactor) | Automatic: 3rd DML in `_refresh_final()` |
| **App name enrichment** | `app_mapping_table` join in manual SQL | `app_mapping_table` join in Python-generated SQL (same logic) |
| **Fraud snapshot** | Manual: run `fraud_development_snapshot.sql` in BQ console | Automatic: `run_fraud_snapshot()` called after all 5 table refreshes |
| **BQ credentials** | N/A (no BQ access) | Workload Identity (Cloud Run) or `BQ_CREDENTIALS_JSON` env var (GitHub Actions) |
| **Aggregate pipeline** | Not present in v1 | `main_aggregate.py` → Master API → GCS (`_AGG_latest.csv`) |
| **Container** | None — bare Python in GitHub Actions runner | Docker (python:3.11-slim), built via Cloud Build, stored in Artifact Registry |

---

## 3. BigQuery Queries — Old vs New

### 3.1 Staging / Ingest

#### Old: External Table (manual, BQ console)
```sql
-- No Python-managed staging. Data was read directly from GCS via external tables:
-- af.Installs, af.BlockedIns, af.PAI, af.Events, af.PAE
-- These were BigQuery External Tables with schema defined in BQ console,
-- pointing to: gs://af-data-alsello/{report_type}/...csv

-- No BQ Load Job. No staging native table.
-- External tables re-read GCS on every query (slower, schema-fragile).
```

#### New: BQ Load Job (Python-triggered, `bigquery.py:_load_staging`)
```python
# Python reads the CSV header from GCS first, builds all-STRING schema:
schema = [bigquery.SchemaField(col, "STRING") for col in csv_headers]

cfg = bigquery.LoadJobConfig(
    source_format=bigquery.SourceFormat.CSV,
    skip_leading_rows=1,
    schema=schema,                    # explicit all-STRING — no autodetect
    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    allow_quoted_newlines=True,
    allow_jagged_rows=True,
)
job = client.load_table_from_uri(
    "gs://af-data-alsello/{report_type}/{report_type}_combined_RAW_latest.csv",
    "project-604d3aec-77bc-4575-876.af.{report_type}_staging",
    job_config=cfg
)
job.result()
```
**Why all-STRING?** Autodetect inferred `INT64` for `OS Version` from the first N rows, then failed when it encountered `18.6.2`. Explicit STRING prevents type conflicts across all columns.

---

### 3.2 _final Table Refresh

#### Old: Manual SQL (`refresh_final_tables_rolling.sql`)
```sql
-- Example for Installs. Same pattern repeated for BlockedIns, PAI, Events, PAE.
-- Source: external table af.Installs (reads from GCS CSV directly)
BEGIN
  DECLARE dates ARRAY<DATE>;
  DECLARE target_columns STRING;
  DECLARE select_columns STRING;

  -- Step 1: Collect dates present in the external table (re-reads GCS every run)
  SET dates = COALESCE((
    SELECT ARRAY_AGG(DISTINCT DATE(Event_Time))
    FROM `project-604d3aec-77bc-4575-876.af.Installs`
  ), ARRAY<DATE>[]);

  -- Step 2: Delete those dates from _final
  DELETE FROM `project-604d3aec-77bc-4575-876.af.installs_final`
  WHERE DATE(Event_Time) IN UNNEST(dates);

  -- Step 3: Dynamically build column list via INFORMATION_SCHEMA
  SET target_columns = (
    SELECT STRING_AGG(FORMAT('`%s`', source.column_name), ', ' ORDER BY source.ordinal_position)
    FROM `project-604d3aec-77bc-4575-876.af.INFORMATION_SCHEMA.COLUMNS` source
    JOIN `project-604d3aec-77bc-4575-876.af.INFORMATION_SCHEMA.COLUMNS` target
      ON source.column_name = target.column_name
    WHERE source.table_name = 'Installs'
      AND target.table_name = 'installs_final'
      AND source.column_name != '_FILE_NAME'
      AND source.column_name NOT IN ('App', 'OS', 'install_flag', 'event_flag')
  );

  SET select_columns = ( /* same join, prefixed with s. */ );

  -- Step 4: EXECUTE IMMEDIATE to run the dynamic INSERT
  EXECUTE IMMEDIATE FORMAT("""
    INSERT INTO `project-604d3aec-77bc-4575-876.af.installs_final` (%s, App, OS, install_flag)
    SELECT DISTINCT %s, m.App_Name, m.OS, '1' AS install_flag
    FROM `project-604d3aec-77bc-4575-876.af.Installs` s         -- external table!
    LEFT JOIN (
      SELECT App_ID, ANY_VALUE(App_Name) AS App_Name, ANY_VALUE(OS) AS OS
      FROM `project-604d3aec-77bc-4575-876.af.app_mapping_table`
      GROUP BY App_ID
    ) m ON s.App_ID = m.App_ID
  """, target_columns, select_columns);

  -- Step 5: 90-day retention (added in refactor commit)
  DELETE FROM `project-604d3aec-77bc-4575-876.af.installs_final`
  WHERE DATE(Event_Time) < DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY);
END;
-- Repeated 5× (Installs, BlockedIns, PAI, Events, PAE)
```

**Problems with old approach:**
- `EXECUTE IMMEDIATE` + `INFORMATION_SCHEMA` joins to build column lists = complex, slow
- Must be run manually after every pipeline execution
- External tables re-read GCS on every query (no caching, fragile to file renames)
- Column list discovery queried BQ metadata at SQL-runtime rather than Python-runtime

#### New: Python-generated DML (`bigquery.py:_refresh_final`)
```python
# Python fetches table schemas once and builds column lists at the Python level
staging_fields = client.get_table(f"{dataset_ref}.{staging}").schema
final_field_names = {f.name for f in client.get_table(f"{dataset_ref}.{final}").schema}

skip = {"App", "OS", "install_flag", "event_flag", "_FILE_NAME"}
common = [f.name for f in staging_fields if f.name in final_field_names and f.name not in skip]
target_cols = ", ".join(f"`{c}`" for c in common)
select_cols  = ", ".join(f"s.`{c}`" for c in common)
```

```sql
-- Executed programmatically. Example for installs (staging → installs_final):
BEGIN
  DECLARE dates ARRAY<DATE>;

  -- Step 1: Collect dates from staging (native table, fast)
  SET dates = COALESCE((
    SELECT ARRAY_AGG(DISTINCT DATE(Event_Time))
    FROM `project-604d3aec-77bc-4575-876.af.installs_staging`
  ), ARRAY<DATE>[]);

  -- Step 2: Delete matching dates from _final
  DELETE FROM `project-604d3aec-77bc-4575-876.af.installs_final`
  WHERE DATE(Event_Time) IN UNNEST(dates);

  -- Step 3: INSERT DISTINCT from staging + app_mapping enrichment
  INSERT INTO `project-604d3aec-77bc-4575-876.af.installs_final`
    (`col1`, `col2`, ..., App, OS, install_flag)
  SELECT DISTINCT s.`col1`, s.`col2`, ..., m.App_Name, m.OS, '1'
  FROM `project-604d3aec-77bc-4575-876.af.installs_staging` s
  LEFT JOIN (
    SELECT App_ID, ANY_VALUE(App_Name) AS App_Name, ANY_VALUE(OS) AS OS
    FROM `project-604d3aec-77bc-4575-876.af.app_mapping_table`
    GROUP BY App_ID
  ) m ON s.App_ID = m.App_ID;

  -- Step 4: 90-day retention
  DELETE FROM `project-604d3aec-77bc-4575-876.af.installs_final`
  WHERE DATE(Event_Time) < DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY);
END;
-- Same SQL pattern fired 5× automatically (installs, blocked, PAI, events, PAE)
```

**Key differences:**
| Aspect | Old SQL | New Python SQL |
|--------|---------|----------------|
| Column discovery | `EXECUTE IMMEDIATE` + `INFORMATION_SCHEMA` join at SQL runtime | Python reads schema at Python runtime, injects into SQL string |
| Source table | External table (re-reads GCS file on every query) | Native staging table (loaded once by BQ Load Job) |
| Trigger | Manual (BQ console or Scheduled Query) | Automatic — Python calls it after every GCS upload |
| Repetition | SQL file repeated 5× for each report type | Single `_refresh_final()` function called 5× with different table names |

---

### 3.3 Fraud Development Snapshot

#### Old: Manual SQL (`fraud_development_snapshot.sql`)
```sql
-- Must be run MANUALLY after refresh_final_tables_rolling.sql completes.
-- If forgotten, snapshot can go days/weeks stale (was 13 days stale on 2026-06-08).

CREATE TABLE IF NOT EXISTS `project-604d3aec-77bc-4575-876.af.fraud_development_snapshot` (
  snapshot_date DATE, event_date DATE, days_after_event INT64,
  window_start DATE, window_end DATE,
  installs INT64, blocked_installs INT64, pai_installs INT64,
  fraud_installs INT64, total_install_attempts INT64,
  fraud_rate FLOAT64, created_at TIMESTAMP
);

BEGIN
  DECLARE v_snapshot_date DATE DEFAULT CURRENT_DATE();
  DECLARE v_window_start  DATE DEFAULT DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY);
  DECLARE v_window_end    DATE DEFAULT CURRENT_DATE();

  DELETE FROM `...af.fraud_development_snapshot` WHERE snapshot_date = v_snapshot_date;

  INSERT INTO `...af.fraud_development_snapshot` ( ... )
  WITH event_dates AS ( SELECT event_date FROM UNNEST(GENERATE_DATE_ARRAY(...)) ),
  installs AS ( SELECT DATE(Event_Time) AS event_date, COUNT(*) AS installs
                FROM `...af.installs_final`
                WHERE DATE(Event_Time) BETWEEN v_window_start AND v_window_end
                GROUP BY event_date ),
  blocked  AS ( SELECT DATE(Event_Time) AS event_date, COUNT(*) AS blocked_installs
                FROM `...af.blockedins_final` ... ),
  pai      AS ( SELECT DATE(Event_Time) AS event_date, COUNT(*) AS pai_installs
                FROM `...af.pai_final` ... )
  SELECT
    v_snapshot_date, event_date,
    DATE_DIFF(v_snapshot_date, event_date, DAY),
    v_window_start, v_window_end,
    installs, blocked_installs, pai_installs,
    blocked_installs + pai_installs AS fraud_installs,
    blocked_installs + installs     AS total_install_attempts,
    SAFE_DIVIDE(blocked_installs + pai_installs, blocked_installs + installs) AS fraud_rate,
    CURRENT_TIMESTAMP()
  FROM daily;
END;
```

#### New: Automatic (`bigquery.py:run_fraud_snapshot`)
```python
# Called automatically in pipeline.py after all 5 _final refreshes complete.
# SQL is identical in logic but embedded as a Python string template.
def run_fraud_snapshot(settings: Settings) -> None:
    client = _make_bq_client(bigquery, settings)
    ref = f"{settings.gcp_project}.{settings.bq_dataset}"
    client.query(_FRAUD_SNAPSHOT_CREATE.format(ref=ref)).result()  # CREATE TABLE IF NOT EXISTS
    client.query(_FRAUD_SNAPSHOT_INSERT.format(ref=ref)).result()  # DELETE today + INSERT
```

**Net change:** Same SQL logic, now fired automatically every pipeline run. Snapshot is always ≤24 hours stale.

---

### 3.4 Dashboard View (Unchanged)

```sql
-- fraud_development_dashboard view — unchanged between old and new
CREATE OR REPLACE VIEW `...af.fraud_development_dashboard` AS
WITH base AS (
  SELECT * FROM `...af.fraud_development_snapshot`
),
with_previous AS (
  SELECT *,
    LAG(fraud_rate) OVER (PARTITION BY event_date ORDER BY snapshot_date) AS previous_snapshot_fraud_rate
  FROM base
)
SELECT *,
  fraud_rate - previous_snapshot_fraud_rate AS fraud_rate_change,
  SAFE_DIVIDE(fraud_rate - previous_snapshot_fraud_rate, previous_snapshot_fraud_rate) AS fraud_rate_change_percent,
  CASE
    WHEN previous_snapshot_fraud_rate IS NULL THEN 'No Previous Snapshot'
    WHEN fraud_rate > previous_snapshot_fraud_rate THEN 'Increased'
    WHEN fraud_rate < previous_snapshot_fraud_rate THEN 'Decreased'
    ELSE 'No Change'
  END AS fraud_rate_direction
FROM with_previous;
```

---

## 4. What Changed — Per Feature Area

### 4.1 GCS Upload Pattern

| | Old | New |
|-|-----|-----|
| Blob name | `{report_type}/{report_type}_combined_RAW_{from}_to_{to}.csv` | `{report_type}/{report_type}_combined_RAW_latest.csv` |
| Behavior | New file per run — accumulates indefinitely | Overwrites the same blob every run |
| Storage growth | Unbounded (grew to 139 files / ~21 GiB) | ~5 files, ~50 MB total |
| BQ compatibility | Required external tables to be updated manually if structure changed | BQ Load Job re-reads the fixed URI on every run — always current |

### 4.2 BQ Schema Strategy

| | Old | New (autodetect) | New (final fix) |
|-|-----|-----------------|-----------------|
| Schema source | External table schema (manually defined) | BQ autodetect from CSV sample | Explicit all-STRING (reads header from GCS) |
| Problem | Had to match GCS CSV headers exactly | Sampled `OS Version` as INT64, failed on `18.6.2` | None — every column is STRING in staging |
| Fix | N/A | Broke with mixed-type columns | Commit `04516a0` (all-STRING staging) |

### 4.3 Download Window

| | Old | New |
|-|-----|-----|
| Default | `--period this_month` (entire calendar month) | `--lookback-days 7` (rolling 7-day window) |
| Issue with old | Growing download size as month progresses; large CSVs near month-end | Fixed: always 7 days |
| Manual override | `--from-date` / `--to-date` | Same flags still work |

### 4.4 App Config Source

| | Old | New |
|-|-----|-----|
| Default | `CONFIG_SOURCE=static` (hardcoded `DEFAULT_RAW_APPS` in `config.py`) | `CONFIG_SOURCE=sheets` (mandatory in Cloud Run) |
| Sheet range | Not used | `App_Mapping!A:F` + `Events!A:B` |
| Update workflow | Edit `config.py` → commit → push → re-deploy | Edit Google Sheet → next run picks it up |

### 4.5 Credentials & Secrets

| | Old | New |
|-|-----|-----|
| AF tokens | GitHub repository secrets | GCP Secret Manager → Cloud Run `--set-secrets` |
| GCS bucket | `GCS_BUCKET` GitHub secret | `GCS_BUCKET` Secret Manager |
| BQ auth | N/A (no BQ access in old pipeline) | Workload Identity (Cloud Run SA) **or** `BQ_CREDENTIALS_JSON` env var for GitHub Actions fallback |
| Sheets ID | GitHub secret | Secret Manager |

### 4.6 Pipeline Execution Environment

| | Old | New |
|-|-----|-----|
| Runtime | GitHub Actions (ubuntu-latest runner) | Docker container: `python:3.11-slim` on Cloud Run |
| Image management | No Docker; pip install at runtime | Cloud Build → Artifact Registry → Cloud Run |
| Scheduling | GitHub Actions cron (1×/day at 05:30 Jakarta) | Cloud Scheduler: 2×/day (08:30 + 13:30 Jakarta) |
| Resource limits | GitHub Actions default (2 vCPU / 7 GB) | 1 vCPU / 4 GiB, timeout 4h |
| Max retries | N/A (GitHub Actions has retry logic) | `--max-retries 0` (fail fast, no partial re-runs) |

### 4.7 Aggregate Pipeline

| | Old | New |
|-|-----|-----|
| Existence | Not in v1 | Added in `95dd653` — `main_aggregate.py` + `aggregate_*.py` |
| Report type | — | `master_campaign_geo` via AppsFlyer Master API |
| GCS | — | `gs://{GCS_AGG_BUCKET}/master_campaign_geo/…_combined_AGG_latest.csv` |
| Cloud Run Job | — | `af-aggregate-pipeline` — NOT YET CREATED (pending) |
| BQ load | — | Not implemented (GCS only for now) |

### 4.8 Code Structure (Refactor)

| File | Old | New |
|------|-----|-----|
| `main.py` | 40-line argparse + direct date logic | 17-line thin wrapper, delegates to `pipeline.py` |
| `main_aggregate.py` | 35-line duplicate of `main.py` | 17-line thin wrapper |
| `storage.py` | Separate `upload_combined_reports` with no shared helper | `_upload_files` helper shared by both raw and aggregate uploads |
| `combiner.py` | Separate `aggregate_combiner.py` existed | Merged into `combiner.py` via `schema_union` param |
| `bigquery.py` | Did not exist | New module: staging load + _final refresh + fraud snapshot |
| `pipeline.py` | `build_arg_parser` lived in `main.py` | Shared `build_arg_parser` + `resolve_date_ranges` used by both mains |

---

## 5. Deployment Flow — Old vs New

### Old Deployment

```
Developer workstation
    │
    ▼
git push → github.com/AlselloDM/af-raw-pipeline
    │
    └── [GitHub Actions: .github/workflows/appsflyer-raw.yml]
            Trigger: push to main OR cron 30 22 * * *
            Runner: ubuntu-latest
            Steps:
              1. Checkout
              2. google-github-actions/auth (Workload Identity)
              3. setup-python@v5 (Python 3.11, pip cache)
              4. pip install -r requirements.txt
              5. python main.py --lookback-days 7
                 (sets CONFIG_SOURCE=sheets, reads from Google Sheets)
            ──────────────────────────────────────────────
            After run completes — MANUAL STEPS REQUIRED:
              6. Open BQ console
              7. Run refresh_final_tables_rolling.sql
              8. Run fraud_development_snapshot.sql
```

**To update code:**
1. Edit Python files locally
2. `git push` → GitHub Actions re-runs on next cron

**To update secrets:**
- GitHub repository settings → Secrets

---

### New Deployment

```
Developer workstation
    │
    ▼
git push → github.com/AlselloDM/af-raw-pipeline
    │                                          │
    │                                          └── GitHub Actions (backup, manual trigger only)
    │
    ▼
[Cloud Build — manual trigger or CI hook]
    gcloud builds submit . --config cloud_run_job/cloudbuild.yaml \
      --substitutions "_REGION=asia-southeast2,_REPOSITORY=af-pipeline,_IMAGE=af-raw-pipeline"

    Steps in cloudbuild.yaml:
      1. docker build -f cloud_run_job/Dockerfile -t asia-southeast2-docker.pkg.dev/…/af-raw-pipeline:latest .
         (copies AF_Raw_Project/ into /app/AF_Raw_Project/, sets CMD to main.py --lookback-days 7)
      2. Push image to Artifact Registry

    │
    ▼
[gcloud run jobs update af-raw-pipeline …]   (if job already exists)
    or
[gcloud run jobs create af-raw-pipeline …]   (first time)

    Job config:
      --image: asia-southeast2-docker.pkg.dev/…/af-raw-pipeline:latest
      --region: asia-southeast2
      --service-account: appsflyer-raw-uploader@….iam.gserviceaccount.com
      --memory: 4Gi  --cpu: 1  --task-timeout: 14400  --max-retries: 0
      --set-env-vars: CONFIG_SOURCE=sheets, GCP_PROJECT=…, TZ=Asia/Jakarta, …
      --set-secrets: APPSFLYER_TOKEN_*, GCS_BUCKET, GOOGLE_SHEETS_SPREADSHEET_ID

    │
    ▼
[Cloud Scheduler] — no action needed after job is created

    af-raw-pipeline-daily : 30 5 * * * Asia/Jakarta → triggers Cloud Run Job
    af-raw-pipeline-noon  : 30 10 * * * Asia/Jakarta → triggers Cloud Run Job
    (both POST to https://asia-southeast2-run.googleapis.com/…/jobs/af-raw-pipeline:run)
```

**To update code:**
1. Edit Python or Dockerfile locally
2. `git push`
3. Run `gcloud builds submit …` to rebuild image
4. Run `gcloud run jobs update af-raw-pipeline --image …` to point job to new image

**To update secrets:**
- `gcloud secrets versions add SECRET_NAME --data-file=…`
- Cloud Run automatically uses `:latest` version on next job execution

**To update app list / event mapping:**
- Edit Google Sheet → no redeploy needed, picked up on next run

**Manual test run:**
```powershell
gcloud run jobs execute af-raw-pipeline --region asia-southeast2 --project project-604d3aec-77bc-4575-876 --wait
```

---

## 6. Billing Breakdown (Current)

All prices are GCP public list prices as of mid-2026, `asia-southeast2` (Jakarta) region.
Estimates assume 2 pipeline runs/day, ~30 min each, 30 days/month.

---

### 6.1 Cloud Run Jobs

| Metric | Calculation | Monthly cost |
|--------|-------------|-------------|
| vCPU-seconds | 2 runs/day × 1,800s/run × 1 vCPU × 30 days = 108,000 vCPU-s | **Free** (within 180,000 vCPU-s free tier) |
| GiB-seconds | 2 × 1,800 × 4 GiB × 30 = 432,000 GiB-s | 432,000 − 360,000 = 72,000 × $0.0000025 = **$0.18** |
| **Total** | | **~$0.18/month** |

> If noon scheduler is disabled (1 run/day): 216,000 GiB-s → entirely within free tier → **$0.00**

---

### 6.2 Cloud Scheduler

| Metric | Calculation | Monthly cost |
|--------|-------------|-------------|
| Jobs | 2 active jobs (daily + noon) | **Free** (3 jobs free per GCP project) |
| **Total** | | **$0.00** |

> Note: aggregate pipeline scheduler (when created) would be the 3rd free job.

---

### 6.3 Artifact Registry

| Metric | Calculation | Monthly cost |
|--------|-------------|-------------|
| Storage | ~500 MB Docker image × 1 tag | 0.5 GB × $0.10/GB = **$0.05** |
| Network | Only pulled on job startup (cached within region) | Negligible |
| **Total** | | **~$0.05/month** |

---

### 6.4 Secret Manager

| Metric | Price | Quantity | Monthly cost |
|--------|-------|----------|-------------|
| Active secret versions | $0.06/version/month | ~10 secrets | $0.60 |
| Access operations | $0.03/10,000 | 2 runs × 7 secrets × 30 = 420 → 0.042k | ~$0.00 |
| **Total** | | | **~$0.60/month** |

---

### 6.5 Cloud Storage (GCS)

| Bucket | Content | Storage | Monthly cost |
|--------|---------|---------|-------------|
| `af-data-alsello` (current) | 5 `_latest.csv` files, ~10 MB each = ~50 MB | 0.05 GB × $0.020 = $0.001 | ~$0.00 |
| `af-data-alsello` (old files) | 139 accumulated date-stamped files, ~21 GiB | 21 × $0.020 = **$0.42** | **$0.42** ⚠️ |
| `af-raw-automation` (dead bucket) | ~55 MiB, unused | 0.055 × $0.020 = $0.001 | ~$0.00 |
| Class A ops (uploads) | 5 uploads × 2 runs × 30 = 300 → $0.00 | — | ~$0.00 |
| **Total** | | | **~$0.42/month** |

> **$0.42/month is wasted on old accumulated files.** Cleanup is pending (see [Pending Tasks](#pending-tasks)).

---

### 6.6 BigQuery

| Component | Detail | Monthly cost |
|-----------|--------|-------------|
| **BQ Load Jobs** | Loading from GCS to BQ is **free** | **$0.00** |
| **Active logical storage** | 5 staging + 5 final tables, ~90-day rolling window. Estimated ~3 GB total | 3 × $0.020 = **$0.06** |
| **DML queries** (DELETE + INSERT) | ~5 report types × 2 queries × 2 runs × 30 = 600 queries. Data scanned: ~500 MB/run × 60 runs = ~30 GB/month | **$0.00** (within 10 TB free tier) |
| **Fraud snapshot query** | Scans installs_final + blockedins_final + pai_final, 7-day window. ~100 MB/run × 60 = ~6 GB/month | **$0.00** (within free tier) |
| **Dashboard view** (Looker Studio) | Queried on-demand by users. Estimated ~1-2 GB scanned per session | **$0.00** (within free tier) |
| **Total** | | **~$0.06/month** |

> BQ queries will start incurring cost only if total monthly query volume exceeds **10 TB**. At current scale, this is nowhere close.

---

### 6.7 Cloud Build

| Metric | Detail | Monthly cost |
|--------|--------|-------------|
| Build time | ~3-5 min per deploy. 120 min/day free | **$0.00** (only built on code changes, not daily) |

---

### 6.8 Total Monthly Cost Summary

| Service | Current cost | With optimizations |
|---------|-------------|-------------------|
| Cloud Run | ~$0.18 | **$0.00** (disable noon run) |
| Cloud Scheduler | $0.00 | $0.00 |
| Artifact Registry | ~$0.05 | $0.05 |
| Secret Manager | ~$0.60 | $0.60 |
| GCS (active) | ~$0.00 | $0.00 |
| GCS (old files) | ~$0.42 | **$0.00** (after cleanup) |
| BigQuery | ~$0.06 | $0.06 |
| Cloud Build | $0.00 | $0.00 |
| **TOTAL** | **~$1.31/month** | **~$0.71/month** |

---

### 6.9 Cost Optimization Opportunities

#### Implemented
- **Fixed-name GCS blobs (`_latest.csv`)** — prevents unbounded GCS growth. Without this, running 2×/day would generate ~60 files/month.
- **90-day BQ retention** — keeps `_final` tables from growing unbounded; limits BQ storage cost.
- **All-STRING staging schema** — avoids failed BQ Load Jobs that would waste retry costs.

#### Under Revision / Pending
1. **Disable noon Cloud Scheduler job** — halves Cloud Run usage (already within free tier), halves API calls to AppsFlyer (API rate limit concern), halves Secret Manager access operations. Tradeoff: data is only ~8 hours stale at end of day instead of ~2 hours.

2. **Clean old GCS files** — 139 files in `af-data-alsello`, ~21 GiB, costing ~$0.42/month. Safe to delete after confirming the new `_latest.csv` pattern is working. Command:
   ```bash
   gsutil -m rm "gs://af-data-alsello/**/*_combined_RAW_2026-*.csv"
   # verify first with: gsutil ls gs://af-data-alsello/ | grep -v _latest
   ```

3. **Delete `af-raw-automation` bucket** — dead bucket (55 MiB), no active pipeline uses it. Negligible cost but clean housekeeping.
   ```bash
   gsutil rm -r gs://af-raw-automation
   ```

4. **BQ table partitioning on `_final` tables** — partition by `DATE(Event_Time)`. Currently not needed (queries are within free tier), but important before data grows past a few GB. Partitioned tables make the `DELETE WHERE DATE(Event_Time) IN (dates)` dramatically cheaper — only scans the specific date partitions, not the full table.

5. **BQ clustering** — cluster `_final` tables by `App` or `App_ID`. Reduces bytes scanned on Looker Studio queries that filter by app name.

---

## 7. BigQuery Data Model — Ingestion & Looker Studio Consumption

### 7.1 Full Data Lineage

```
Google Sheets (App_Mapping!A:F + Events!A:B)
    │ app_id, account, enabled, timezone, App_Name, OS
    │ app, event_names (comma-separated)
    ▼
[Pipeline: config.py + sheets.py]
    │ Builds: apps list + event_mapping dict
    ▼
AppsFlyer API ──────────────────────────────────────────────────────────────
    │                                                                        │
    │  Raw Pull API (5 report types)          Master API (aggregate)         │
    │  Bearer token per account               Bearer token per account       │
    ▼                                                                        ▼
Per-app CSV files                                Per-app aggregate CSV files
Individual_Raw_AF/{report_type}/*.csv            Individual_Aggregate_AF/master_campaign_geo/*.csv
    │                                                                        │
    ▼ [combiner.py — Pandas streaming]           ▼ [aggregate_combiner — schema_union]
{report_type}_combined_RAW_latest.csv            master_campaign_geo_combined_AGG_latest.csv
    │                                                                        │
    ▼ [storage.py — upload to GCS]               ▼ [storage.py — upload to GCS]
gs://af-data-alsello/                            gs://{GCS_AGG_BUCKET}/
  {report_type}/                                   master_campaign_geo/
  {report_type}_combined_RAW_latest.csv            master_campaign_geo_combined_AGG_latest.csv
    │                                                      │
    ▼ [bigquery.py — BQ Load Job, all-STRING]             [No BQ load yet — GCS only]
af.{report_type}_staging  (WRITE_TRUNCATE)
    │
    ▼ [bigquery.py — _refresh_final() DML]
af.{report_type}_final    (rolling 90 days, enriched)
    │
    ├── LEFT JOIN af.app_mapping_table  ←── static reference table
    │       (App_ID → App_Name + OS)
    ▼
af.fraud_development_snapshot  (daily, auto-inserted)
    │
    ▼
af.fraud_development_dashboard  (BQ View — adds LAG window metrics)
    │
    ▼
Looker Studio Dashboard
```

---

### 7.2 BQ Tables — Purpose, Source, Columns, Lifetime

#### Staging Tables (5 tables — one per report type)

These are intermediate tables. They exist only to bridge GCS → `_final`. They are fully replaced (`WRITE_TRUNCATE`) on every pipeline run.

| Table | Source API endpoint | GCS file loaded | Schema |
|-------|---------------------|-----------------|--------|
| `installs_staging` | `/installs_report/v5` | `installs_combined_RAW_latest.csv` | All-STRING, matches CSV headers |
| `blocked_staging` | `/blocked_install_postbacks/v5` | `blocked_combined_RAW_latest.csv` | All-STRING |
| `pai_staging` | `/detection/v5` (fraud) | `PAI_combined_RAW_latest.csv` | All-STRING |
| `events_staging` | `/in_app_events_report/v5` | `events_combined_RAW_latest.csv` | All-STRING |
| `pae_staging` | `/fraud-post-inapps/v5` (fraud) | `PAE_combined_RAW_latest.csv` | All-STRING |

**Key property:** All columns are `STRING` type in staging. Type coercion (e.g. `Event_Time` → `TIMESTAMP`) happens at query time in `_final` via `DATE(Event_Time)`. This avoids schema conflicts caused by mixed-format values like `OS Version = 18.6.2`.

**Lifetime:** Data from the last pipeline run only. Previous run's data is gone (`WRITE_TRUNCATE`). Not used by Looker Studio directly.

---

#### `app_mapping_table` — Reference

Manually maintained. Maps `App_ID` (the AppsFlyer identifier, e.g. `com.kraken.invest.app`) to human-readable `App_Name` and `OS` label. Used in the LEFT JOIN during `_final` refresh.

```
App_ID               → App_Name      OS
com.kraken.invest.app  KrakenAOS     AOS
id1481947260           KrakenIOS     IOS
com.kraken.trade       KrakenProAOS  AOS
...
```

Rows with no match in `app_mapping_table` still land in `_final` but with `App = NULL` and `OS = NULL`.

---

#### `_final` Tables (5 tables — enriched, rolling 90 days)

These are the primary query targets. Each contains the last 90 calendar days of data, enriched with the app mapping.

| Table | Report type | Flag column | Key extra columns vs staging |
|-------|------------|------------|------------------------------|
| `installs_final` | Raw installs | `install_flag = '1'` | `App` (App_Name), `OS` |
| `blockedins_final` | Blocked install postbacks | `install_flag = '1'` | `App`, `OS` |
| `pai_final` | Post-attribution fraud installs | `install_flag = '1'` | `App`, `OS` |
| `events_final` | In-app events | `event_flag = '1'` | `App`, `OS` |
| `pae_final` | Post-attribution fraud events | `event_flag = '1'` | `App`, `OS` |

**What's in each row:**
- All raw CSV columns from the AppsFlyer API response (as STRING, matching the source)
- `App` — human-readable app name from `app_mapping_table`
- `OS` — `AOS` or `IOS` from `app_mapping_table`
- `install_flag` or `event_flag` — always `'1'`, used to count rows without a separate COUNT query in Looker

**Key columns present in all _final tables:**
- `Event_Time` — event timestamp (STRING in staging, used as `DATE(Event_Time)` for filtering/partitioning)
- `App_ID` — AppsFlyer app identifier (used for the `app_mapping_table` join)
- `Media_Source`, `Campaign`, `Ad_Set`, `Ad` — attribution dimensions
- `Country_Code`, `Platform` — geo/device dimensions

**Additional columns in fraud tables** (`pai_final`, `pae_final`, `blockedins_final`):
- `blocked_reason`, `blocked_sub_reason` — why the install/event was flagged
- `fraud_reason`, `fraud_sub_reason`, `rejection_reason` — fraud classification
- `detection_date` — when the fraud was detected (may differ from `Event_Time`)
- `match_type` — attribution match method (fingerprint, id matching, etc.)
- `device_category` — device type

**Lifetime:** Rolling 90 days. On each pipeline run, dates present in `_staging` are deleted from `_final` and re-inserted. Then any rows older than `CURRENT_DATE - 90` are purged.

---

#### `fraud_development_snapshot` — Daily Snapshot

Accumulates one row per `(snapshot_date, event_date)` pair. This is what powers the fraud development tracking in Looker Studio.

```
snapshot_date  event_date   installs  blocked  pai  fraud_rate  days_after_event
2026-06-25     2026-06-19   1,203     87       12   0.0817      6
2026-06-25     2026-06-20   1,187     92       15   0.0905      5
2026-06-25     2026-06-21   1,201     81       11   0.0765      4
...
2026-06-24     2026-06-19   1,200     85       11   0.0800      5   ← yesterday's view of same event_date
```

**Purpose:** AppsFlyer data is retroactive — blocked installs and PAI get detected days after the install event. This table lets Looker Studio show how the fraud rate for a given `event_date` changes across successive pipeline runs (`snapshot_date`). A single `event_date` will appear in multiple rows with different `snapshot_date` values.

**Schema:**

| Column | Type | Description |
|--------|------|-------------|
| `snapshot_date` | DATE | The date this snapshot was taken (= `CURRENT_DATE` at pipeline run time) |
| `event_date` | DATE | The install event date being measured |
| `days_after_event` | INT64 | `snapshot_date - event_date` — how many days of data have accumulated |
| `window_start` | DATE | Start of the lookback window (= `snapshot_date - 7`) |
| `window_end` | DATE | End of the window (= `snapshot_date`) |
| `installs` | INT64 | COUNT(*) from `installs_final` for this `event_date` |
| `blocked_installs` | INT64 | COUNT(*) from `blockedins_final` for this `event_date` |
| `pai_installs` | INT64 | COUNT(*) from `pai_final` for this `event_date` |
| `fraud_installs` | INT64 | `blocked_installs + pai_installs` |
| `total_install_attempts` | INT64 | `blocked_installs + installs` |
| `fraud_rate` | FLOAT64 | `SAFE_DIVIDE(fraud_installs, total_install_attempts)` |
| `created_at` | TIMESTAMP | When this row was written |

**Growth:** Each run adds 8 rows (7 event_dates + today). With 2 runs/day × 30 days = 60 runs/month → ~480 rows/month. Very small table.

---

#### `fraud_development_dashboard` — BQ View (Looker Studio source)

Built on top of `fraud_development_snapshot`. Adds day-over-day change metrics using a `LAG` window function.

```sql
-- Core logic:
LAG(fraud_rate) OVER (PARTITION BY event_date ORDER BY snapshot_date)
AS previous_snapshot_fraud_rate
```

**Added columns vs snapshot table:**

| Column | Type | Description |
|--------|------|-------------|
| `previous_snapshot_fraud_rate` | FLOAT64 | Fraud rate from the previous snapshot for the same `event_date` |
| `fraud_rate_change` | FLOAT64 | `fraud_rate − previous_snapshot_fraud_rate` (absolute delta) |
| `fraud_rate_change_percent` | FLOAT64 | `SAFE_DIVIDE(change, previous_rate)` (relative delta) |
| `fraud_rate_direction` | STRING | `'Increased'`, `'Decreased'`, `'No Change'`, or `'No Previous Snapshot'` |

This is the **only table Looker Studio needs** for the fraud development dashboard. It contains everything needed without additional joins.

---

### 7.3 What Looker Studio Consumes

```
Looker Studio
    │
    ├── fraud_development_dashboard  (BQ View) ──── primary data source
    │       Fields used:
    │       • Dimensions:  snapshot_date, event_date, fraud_rate_direction
    │       • Metrics:     fraud_rate, fraud_rate_change, fraud_rate_change_percent
    │       •              installs, blocked_installs, pai_installs, fraud_installs
    │       •              total_install_attempts, days_after_event
    │       • Filters:     typically snapshot_date = MAX(snapshot_date) for "today's view"
    │                      or event_date range for trend analysis
    │
    └── (optionally direct) installs_final / events_final / blockedins_final
            Fields used (if connected separately):
            • App, OS, Media_Source, Campaign, Country_Code
            • Event_Time (for date filtering)
            • install_flag / event_flag (for row counting)
```

**How Looker reads the view:** Looker Studio sends a SQL query to BigQuery each time the dashboard loads or a filter changes. The view definition is inlined — BQ rewrites it into a single query against `fraud_development_snapshot`. Because the snapshot table is small (~hundreds of rows), this query is near-instant and scans very little data.

**Common dashboard patterns:**

| Chart type | Dimensions | Metric | Filter |
|------------|-----------|--------|--------|
| Fraud rate over event dates (today's view) | `event_date` | `fraud_rate` | `snapshot_date = MAX(snapshot_date)` |
| Fraud rate development (heatmap) | `event_date` × `snapshot_date` | `fraud_rate` | last N days |
| Day-over-day change direction | `event_date` | `fraud_rate_direction` | `snapshot_date = today` |
| Install volume vs fraud volume | `event_date` | `installs`, `fraud_installs` | current snapshot |
| PAI vs Blocked split | `event_date` | `blocked_installs`, `pai_installs` | current snapshot |

**Key dependency chain for fresh data:**
```
Pipeline runs
    → staging loaded (BQ Load Job)
    → _final refreshed (DELETE + INSERT)
    → fraud_development_snapshot updated (DELETE today + INSERT)
    → fraud_development_dashboard view auto-reflects new snapshot
    → Looker Studio shows updated data on next page refresh
```
Typical lag from pipeline trigger to Looker data refresh: **< 5 minutes** (dominated by download time, not BQ operations).

---

### 7.4 Legacy External Tables (Still Exist, No Longer Written To)

These tables were created in the original pipeline and still exist in the `af` dataset. They are **no longer updated** by the current pipeline.

| Table | Original source (GCS file) | Status |
|-------|---------------------------|--------|
| `Installs` | External → `gs://af-data-alsello/installs/installs_combined_RAW_*.csv` | Stale — last file before `_latest.csv` migration |
| `BlockedIns` | External → `gs://af-data-alsello/blocked/blocked_combined_RAW_*.csv` | Stale |
| `PAI` | External → `gs://af-data-alsello/PAI/PAI_combined_RAW_*.csv` | Stale |
| `Events` | External → `gs://af-data-alsello/events/events_combined_RAW_*.csv` | Stale |
| `PAE` | External → `gs://af-data-alsello/PAE/PAE_combined_RAW_*.csv` | Stale |

These are safe to drop once confirmed that `refresh_final_tables_rolling.sql` (which still references them) is no longer needed as a fallback. They do not incur BQ storage cost (external tables don't store data in BQ — only the schema metadata is stored).

---

### 7.5 Aggregate Pipeline — GCS Only (No BQ Yet)

The aggregate pipeline writes to GCS but has no BQ integration:

```
gs://{GCS_AGG_BUCKET}/master_campaign_geo/master_campaign_geo_combined_AGG_latest.csv
```

**Columns** (from Master API `master_campaign_geo` groupings + KPIs):
- Groupings: `install_time`, `app_id`, `pid` (media source), `c` (campaign), `af_c_id`, `geo` (country)
- Base KPIs: `impressions`, `clicks`, `installs`, `cr`, `cost`, `revenue`, `average_ecpi`
- Fraud KPIs: `protect360_total_installs`, `blocked_installs`, `blocked_installs_rate`, `post_attribution_installs`, `post_attribution_installs_rate`, `total_fraudulent_installs`, `fraudulent_installs_rate`
- Event KPIs (per event in Events sheet): `event_counter_{name}`, `unique_users_{name}`, `sales_in_usd_{name}`

**Current state:** Data lands in GCS only. No BQ staging, no `_final` table, not accessible in Looker Studio. Requires a future BQ Load Job + table creation to be queryable.

---

## 8. Looker Studio → BigQuery Cost Analysis

### 8.1 How Looker Studio Bills on BigQuery

Looker Studio uses BigQuery as a live data source. Every time it fetches data it sends a standard SQL query to BQ. BQ charges via **on-demand pricing: $5.00 per TB of bytes scanned**, with the first **1 TB/month free** (shared across the entire GCP project — including the pipeline's own DML queries).

**Important mechanics:**
- **Minimum 10 MB per query** — even if the table is 100 KB, BQ charges you for 10 MB.
- **Full table scan by default** — without partitioning or clustering, BQ reads every row regardless of WHERE filters.
- **Column pruning applies** — `SELECT col1, col2` scans only those columns; `SELECT *` scans everything.
- **Looker Studio built-in cache** — results are cached for up to 12 hours by default. If two users load the same dashboard within that window, only the first load hits BQ. Users can click "Refresh data" to bypass cache manually.
- **Each chart = 1 BQ query** — a dashboard with 5 charts triggers 5 separate BQ queries per load. Filters that affect multiple charts trigger re-queries for each.

---

### 8.2 Pipeline's Own BQ Consumption (Monthly Baseline)

Before calculating Looker cost, subtract what the pipeline itself uses from the free tier:

| Operation | Queries/month | Bytes scanned/query | Monthly total |
|-----------|--------------|---------------------|---------------|
| `_staging` load jobs (BQ Load) | 5 types × 60 runs = 300 | **$0** — loads are free | $0 |
| `_refresh_final` DML (DELETE + INSERT × 5 tables) | 5 × 60 = 300 queries | ~100 MB each (staging + final scan) | ~30 GB |
| `run_fraud_snapshot` | 60 queries | ~50 MB (scans 3 `_final` tables) | ~3 GB |
| **Pipeline subtotal** | | | **~33 GB/month** |

**Free tier remaining for Looker Studio: 1,000 GB − 33 GB = ~967 GB/month**

---

### 8.3 Table Size Estimates

BQ bills by bytes scanned. The scanned size depends on row count × column widths.

**AppsFlyer raw report column counts:**

| Table | Approx. columns | Why |
|-------|----------------|-----|
| `installs_final` | ~65 | Standard install attribution fields |
| `events_final` | ~70 | Install fields + Event_Name, Event_Value, Event_Revenue, Event_Revenue_USD, Event_Source |
| `blockedins_final` | ~72 | Install fields + 7 `additional_fields` (blocked_reason, blocked_sub_reason, blocked_reason_value, rejected_reason, rejected_reason_value, device_category, match_type) |
| `pai_final` | ~71 | Install fields + 6 `additional_fields` (detection_date, match_type, fraud_reason, fraud_sub_reason, rejected_reason, device_category) |
| `pae_final` | ~82 | Event fields + 15 `additional_fields` (detection_date, gp_click_time, match_type, fraud_reason, rejected_reason, device_download_time, contributor1/2_match_type, device_model, fraud_reasons, fraud_sub_reason, gp_referrer, device_category, event_time_tz, rejected_reason_value) |

**Bytes per row (mix of TIMESTAMP + INT64 + STRING columns):**
~10 typed columns × 8 bytes + ~60 STRING columns × avg 20 bytes = **~1,280 bytes/row** (~1.25 KB)

**Row count estimates (90-day rolling window):**

Crypto/fintech performance marketing volume — conservative vs realistic range:

| Table | Conservative (low volume) | Realistic (active campaigns) |
|-------|--------------------------|------------------------------|
| `installs_final` | 90 days × 2,000/day = **180,000 rows** | 90 × 15,000/day = **1,350,000 rows** |
| `events_final` | 90 × 8,000/day = **720,000 rows** | 90 × 60,000/day = **5,400,000 rows** |
| `blockedins_final` | 90 × 200/day = **18,000 rows** | 90 × 1,500/day = **135,000 rows** |
| `pai_final` | 90 × 80/day = **7,200 rows** | 90 × 600/day = **54,000 rows** |
| `pae_final` | 90 × 40/day = **3,600 rows** | 90 × 300/day = **27,000 rows** |

**Bytes scanned per `SELECT *` query:**

| Table | Conservative | Realistic |
|-------|-------------|-----------|
| `installs_final` | 180,000 × 1.25 KB = **~225 MB** | 1,350,000 × 1.25 KB = **~1.7 GB** |
| `events_final` | 720,000 × 1.25 KB = **~900 MB** | 5,400,000 × 1.25 KB = **~6.75 GB** |
| `blockedins_final` | 18,000 × 1.25 KB = **~23 MB → billed 23 MB** | 135,000 × 1.25 KB = **~169 MB** |
| `pai_final` | 7,200 × 1.25 KB = **~9 MB → billed 10 MB** (minimum) | 54,000 × 1.25 KB = **~68 MB** |
| `pae_final` | 3,600 × 1.25 KB = **~5 MB → billed 10 MB** (minimum) | 27,000 × 1.25 KB = **~34 MB** |
| `fraud_development_snapshot` | 2,880 rows × 100 B = **~0.3 MB → billed 10 MB** (minimum) | same — table stays small forever |

> Note: `fraud_development_snapshot` bytes: 12 columns × mostly DATE (4B) + INT64 (8B) + FLOAT64 (8B) = ~100 bytes/row. After 6 months of 2 runs/day, ~2,880 rows = 288 KB. After 2 years: ~11,520 rows = ~1.1 MB. **Always hits the 10 MB minimum.**

---

### 8.4 Per-Query Cost Breakdown

**BQ on-demand rate: $5.00/TB = $0.000005/MB**

| Data source queried | Conservative scan | Cost/query | Realistic scan | Cost/query |
|--------------------|------------------|-----------|----------------|-----------|
| `fraud_development_dashboard` (view → snapshot) | 10 MB (minimum) | **$0.00005** | 10 MB (minimum) | **$0.00005** |
| `installs_final` | 225 MB | **$0.00113** | 1,700 MB | **$0.00850** |
| `events_final` | 900 MB | **$0.00450** | 6,750 MB | **$0.03375** |
| `blockedins_final` | 23 MB | **$0.000115** | 169 MB | **$0.000845** |
| `pai_final` | 10 MB (minimum) | **$0.00005** | 68 MB | **$0.00034** |
| `pae_final` | 10 MB (minimum) | **$0.00005** | 34 MB | **$0.00017** |

---

### 8.5 Monthly Cost by Usage Scenario

**Assumptions per scenario:**
- A "page load" = 5 charts querying the same data source = 5 BQ queries
- Looker Studio cache = 12 hours (same query within 12h = 0 additional BQ queries)
- 2 pipeline runs/day = data changes 2×/day = cache effectively refreshes 2×/day

---

#### Scenario A — Internal team, daily check (3-5 users)
- 3 users × 2 page loads/day × 5 charts = 30 BQ queries/day
- But with 12h cache: first load per 12h window hits BQ, rest are cached
- Effective BQ queries: ~10/day = **300 queries/month**
- All on `fraud_development_dashboard` (primary source)

| | Conservative | Realistic |
|-|-------------|-----------|
| 300 queries × scan | 300 × 10 MB = 3 GB | same (always 10 MB minimum) |
| Within free tier? | Yes — 3 GB of 967 GB remaining | Yes |
| **Monthly cost** | **$0.00** | **$0.00** |

---

#### Scenario B — Wider team, multiple filter changes (10 users)
- 10 users × 3 page loads/day × 5 charts = 150 BQ queries/day on `fraud_development_dashboard`
- Additional: some users also query `installs_final` or `events_final` directly for ad-hoc reports
  - Estimate: 20 direct queries/day on `installs_final`, 10 on `events_final`
- Cache reduces actual BQ hits by ~50%: 75 + 10 + 5 = **90 BQ queries/day = 2,700/month**

| Source | Queries/month | MB/query | Total GB | Cost (after 967 GB free) |
|--------|--------------|----------|----------|--------------------------|
| `fraud_development_dashboard` | 1,350 | 10 MB | 13.5 GB | $0.00 |
| `installs_final` (conservative) | 300 | 225 MB | 67.5 GB | $0.00 |
| `installs_final` (realistic) | 300 | 1,700 MB | 510 GB | $0.00 |
| `events_final` (conservative) | 150 | 900 MB | 135 GB | $0.00 |
| `events_final` (realistic) | 150 | 6,750 MB | 1,012 GB | **+45 GB over free tier = $0.23** |
| **Conservative total** | | | **216 GB** | **$0.00** |
| **Realistic total** | | | **1,536 GB** | **~$2.68** |

---

#### Scenario C — Heavy usage, auto-refresh enabled, many users (30+ users)
- 30 users × 5 page loads/day × 5 charts = 750 queries/day on dashboard
- Auto-refresh every 30 min on 3 shared dashboards = 6 auto-refreshes/hour × 3 dashboards × 5 charts = 90 auto-queries/hour = 2,160/day
- Cache invalidated by auto-refresh → most queries hit BQ
- Add direct _final table ad-hoc queries: 100/day on `installs_final`, 50/day on `events_final`
- **Total: ~3,000 BQ queries/day = 90,000/month**

| Source | Queries/month | Conservative | Realistic |
|--------|--------------|--------------|-----------|
| `fraud_development_dashboard` | 27,000 | 270 GB → **$0.00** | 270 GB → **$0.00** |
| `installs_final` | 45,000 | 10,125 GB → **$45.79** | 76,500 GB → **$377.67** |
| `events_final` | 22,500 | 20,250 GB → **$96.42** | 151,875 GB → **$754.18** |
| `blockedins_final` | 22,500 | 518 GB → **$0.00** | 3,803 GB → **$14.18** |
| `pai_final` | 22,500 | 225 GB → **$0.00** | 1,530 GB → **$2.81** |
| `pae_final` | 22,500 | 225 GB → **$0.00** | 765 GB → **$0.00** |
| **Pipeline DML** | — | 33 GB | 33 GB |
| **Grand total** | | **~33 TB → $142.21** | **~235 TB → $1,149** |

> **The cost cliff is `events_final`** — it's the biggest table. In the heavy scenario, `events_final` alone becomes the primary cost driver.

---

### 8.6 Summary: What Actually Drives Looker-Related BQ Cost

```
fraud_development_dashboard ──── NEVER a cost concern
   Table stays under 10 MB for years → always billed at the minimum.
   Even 100,000 queries/month = 1,000 GB = just barely touches the free tier.

installs_final ──── Moderate risk at heavy usage
   Conservative: benign up to ~4,000 queries/month before hitting paid tier.
   Realistic volume: exceeds free tier at ~550 queries/month.

events_final ──── Primary cost driver at medium/heavy usage
   Conservative: exceeds free tier at ~1,050 queries/month.
   Realistic volume: exceeds free tier at ~140 queries/month.
   This is the table to optimize first.
```

---

### 8.7 Cost Optimizations for Looker → BQ

Listed by impact, easiest first.

#### 1. Partition `_final` tables by `DATE(Event_Time)` — **highest impact, free**

Without partitioning, every Looker query reads all 90 days even if the chart shows only the last 7 days.

With date partitioning:
- A 7-day filter on a 90-day table → scans 7/90 = **7.8% of rows** instead of 100%
- `events_final` scan drops from 6.75 GB → ~530 MB per query
- Looker Studio automatically passes date filters as partition predicates when connected via the BQ connector

```sql
-- Recreation required (partitioning cannot be added to existing tables in-place)
CREATE TABLE `project-604d3aec-77bc-4575-876.af.events_final_partitioned`
PARTITION BY DATE(Event_Time)
AS SELECT * FROM `project-604d3aec-77bc-4575-876.af.events_final`;
```

Cost reduction on `events_final` (realistic, 7-day filter): 6.75 GB → 0.53 GB = **92% reduction per query**

#### 2. Cluster `_final` tables by `App` — **medium impact, free**

After partitioning, add clustering on `App` (or `Media_Source`). When Looker filters by a single app, BQ skips blocks from other apps within each partition.

```sql
CREATE TABLE ... PARTITION BY DATE(Event_Time) CLUSTER BY App, Media_Source
```

Additional scan reduction: 30-60% depending on how many apps exist and how selective the filter is.

#### 3. BigQuery BI Engine — **eliminates query cost, has its own cost**

BI Engine reserves in-memory capacity that Looker Studio uses instead of scanning BQ tables. Queries against BI Engine-cached tables are **free** (no bytes scanned charge).

Price: $1.04/GB-hour (asia-southeast2) — you pay for the reserved capacity whether or not it's used.

| Reserved capacity | Cost/month | Tables it can hold |
|------------------|-----------|-------------------|
| 1 GB | ~$748/month | `fraud_development_snapshot` (tiny) — overkill |
| 1 GB | ~$748/month | All 5 `_final` tables (conservative, ~1 GB total) |

> At conservative table sizes, BI Engine breaks even vs on-demand if Looker queries exceed ~**150,000 queries/month** against `_final` tables. At realistic sizes, break-even is lower (~15,000 queries/month). For a small team (Scenarios A or B), **BI Engine is not cost-effective** — stick with on-demand.

#### 4. Limit `SELECT *` in Looker Studio — **easy, immediate savings**

Use "Add a field" in Looker Studio to select only the columns each chart needs, instead of connecting a full table. BQ only scans selected columns.

A Looker chart showing `event_date`, `App`, `installs` needs only 3 columns out of ~65.
Scan reduction: 3/65 = **95% less data per query** — no infrastructure changes needed.

#### 5. Set Looker Studio cache to maximum (12h) — **free, reduces query count**

In Looker Studio → Data source settings → set "Data freshness" to **12 hours**. This maximises cache reuse between the 2 daily pipeline runs. Users who load the dashboard between pipeline runs see the same BQ query result from cache — zero additional BQ cost.

#### 6. Scheduled report exports instead of live queries — **for heavy reporting use**

If the primary use is fixed daily reports rather than interactive exploration, export a summary table daily (materialized view or scheduled query) and point Looker at that instead of the raw `_final` tables. The summary table is tiny, cost collapses to $0.

---

### 8.8 Revised Billing with Optimizations Applied

Scenario B (10 users, mixed usage) — with partitioning + column selection applied:

| Source | Queries/month | Scan after optimisation | Cost |
|--------|--------------|------------------------|------|
| `fraud_development_dashboard` | 1,350 | 10 MB (unchanged, already tiny) | $0.00 |
| `installs_final` (partitioned, 7d filter, 10 cols) | 300 | 225 MB × 7/90 × 10/65 = **5.4 MB → billed 10 MB** | $0.00 |
| `events_final` (partitioned, 7d filter, 10 cols) | 150 | 6,750 MB × 7/90 × 10/70 = **67 MB** | $0.00 |
| **Total** | | **~2.3 GB** | **$0.00** |

Scenario C (30 users, heavy, with optimisations):

| Source | Queries/month | Optimised scan | Cost |
|--------|--------------|----------------|------|
| `fraud_development_dashboard` | 27,000 | 270 GB | $0.00 |
| `installs_final` | 45,000 | 45,000 × 10 MB = 450 GB | $0.00 |
| `events_final` | 22,500 | 22,500 × 67 MB = 1,508 GB | **+541 GB over free tier = $2.71** |
| Other `_final` tables | 45,000+ | ~450 GB | $0.00 |
| Pipeline DML | — | 33 GB | $0.00 |
| **Optimised total** | | **~2,711 GB** | **~$2.71/month** |

**vs $1,149/month unoptimised** — a 99.8% reduction.

---

### 8.9 Looker Cost Quick Reference

| Usage | Optimised | Unoptimised |
|-------|-----------|-------------|
| `fraud_development_dashboard` only (any team size) | **$0.00** | **$0.00** |
| Small team, _final tables, casual use (Scenario A) | **$0.00** | **$0.00** |
| Medium team, _final tables, daily use (Scenario B) | **$0.00** | **$0–$2.68** |
| Large team, heavy dashboard use (Scenario C) | **~$2.71/month** | **~$142–$1,149/month** |

**The single highest-leverage action:** partition `events_final` and `installs_final` by `DATE(Event_Time)`. Free to implement, immediately reduces per-query scan by 85-95%.

---

## Pending Tasks

| Task | Status | Notes |
|------|--------|-------|
| Create `af-aggregate-pipeline` Cloud Run Job | Pending | Same image, `--command python --args "main_aggregate.py,--lookback-days,7"` |
| Create `GCS_AGG_BUCKET` Secret Manager secret | Pending | Required by aggregate job |
| Clean old GCS files (139 files, ~21 GiB) | Pending | Run after aggregate pipeline confirmed working |
| Delete `af-raw-automation` bucket (55 MiB, dead) | Pending | Safe to delete |
| Decide: disable noon scheduler | Under discussion | Saves half the Cloud Run cost + halves API calls |
| Run `fraud_development_snapshot.sql` manually | Done (automated) | Now runs automatically each pipeline execution |
