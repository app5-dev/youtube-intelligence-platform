# YouTube Intelligence — Nimbus-inspired dashboard v2

A professional, dark analytics UI for **real data** stored in Apache Iceberg Gold on HDFS.

## What this version changes

- Premium visual identity: dark navy canvas, violet/cyan accents, refined sidebar, section headers, KPI cards.
- Overview, Video Analytics, Channel Analytics, Monthly Cohorts, Platform Health, Sentiment Intelligence and Data Explorer.
- Global channel and date range filters; publication vs ingestion dates.
- Top video details, search, interactive Altair hover charts, CSV exports.
- Health stats from actual Iceberg Gold, with uninstrumented services explicitly labeled unmonitored.
- Maintains current PyHive + Spark Thrift integration (`auth='NOSASL'`).

## Integration into the existing project

Your existing repository structure:

```text
youtube-intelligence-platform/
├── dashboard/
│   ├── app.py                 <- replace with this version
│   ├── .streamlit/config.toml <- replace with this version
│   ├── requirements.txt
│   └── Dockerfile
└── docker-compose.yml
```

**Before replacing files**, back up your existing dashboard:

```powershell
Copy-Item .\dashboard\app.py .\dashboard\app_before_nimbus_v2.py
```

Extract this zip and copy its *contents* into `./dashboard/` (do not nest the zip directory inside `dashboard`). Then from the project root:

```powershell
docker compose config --quiet
docker compose up -d --build --no-deps dashboard
docker logs --tail 40 youtube-dashboard
```

Open http://localhost:8503

This is a rebuild of **only** the dashboard. Existing Spark/HDFS services must not be recreated as part of this step.

## Required environment

```yaml
environment:
  SPARK_THRIFT_HOST: youtube-spark
  SPARK_THRIFT_PORT: "10000"
  SPARK_THRIFT_USER: spark
```

Spark Thrift Server must be listening and configured with the Iceberg Gold Hadoop catalog. This app cannot start the server itself. The working SQL smoke test is:

```powershell
docker exec youtube-dashboard python -c "from pyhive import hive; c=hive.Connection(host='youtube-spark',port=10000,username='spark',auth='NOSASL'); q=c.cursor(); q.execute('SELECT COUNT(*) FROM lakehouse.gold.video_metrics'); print(q.fetchall()); q.close(); c.close()"
```

## Data correctness

- Date range filters videos by `published_at` or `source_video_ingested_at`.
- View / like counts represent the latest cumulative data in Gold, **not** views/likes acquired within the selected date range.
- `NULL` engagement rates stay unavailable; no arbitrary substitution with zero.
- `Platform Health` measurements are from the **full Gold dataset**, not date-filtered content.
- Kafka, Postgres processing, HDFS capacity, and executor health require separate instrumentation.
- Sentiment predictions remain unavailable until the NLP model is integrated.

## Validated scope

- Python syntax compile: passed.
- No live execution against your Docker network from this artifact environment. Verify visual rendering and SQL queries in your running environment after copying.
