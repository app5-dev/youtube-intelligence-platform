# YouTube Intelligence — Nimbus-inspired Streamlit MVP

This project builds a **custom Streamlit dashboard inspired by Nimbus BI**; it is **not a copy of Nimbus source**. It does not use fabricated data.

## Features

- Overview, video analytics, channel analytics, publication-month cohorts, platform health, sentiment placeholder and data explorer.
- Global date range: all, 7/30/90 days, 12 months, custom; publication date or source-video ingestion date.
- Global channel selection; date filters apply at video grain and roll up on the filtered rows.
- Health: Gold duplicate IDs, missing counters, zero-view video counts, computed-at timestamp. Kafka and infrastructure statuses explicitly unmonitored.
- Null counters are not automatically zero in engagement-rate calculations.

## Requirements

- Existing Spark/HDFS/Iceberg warehouse and Gold tables under `lakehouse.gold`.
- Spark Thrift Server with catalog settings **equivalent to existing Spark SQL**.
- Network visibility to the Thrift Server from the dashboard.

## A. Configure Thrift Server

First confirm the scripts exist in your current container:

```powershell
docker exec youtube-spark ls /opt/spark/sbin/start-thriftserver.sh
```

Example start (on the *existing* Spark container). Avoid starting a second instance if one exists:

```powershell
docker exec -d youtube-spark /opt/spark/sbin/start-thriftserver.sh --master "local[2]" --conf "spark.jars.ivy=/tmp/iceberg-ivy" --packages "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0" --conf "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions" --conf "spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog" --conf "spark.sql.catalog.lakehouse.type=hadoop" --conf "spark.sql.catalog.lakehouse.warehouse=hdfs://namenode:8020/youtube/iceberg/warehouse" --hiveconf "hive.server2.thrift.port=10000" --hiveconf "hive.server2.thrift.bind.host=0.0.0.0"
```

Spark Thrift Server consumes resources; ensure `local[2]` has enough capacity for your Spark workloads. Its launch scripts may daemonize and log to `/opt/spark/logs/`. Inspect logs if connection fails. Bind to an internal Docker network only; **do not publish port 10000 to the internet**. Authentication in the provided sample uses NOSASL, appropriate **only within your trusted local development network**.

## B. Run dashboard in Docker Compose

Place this directory at the project root as `dashboard/`, then add the following as an additional service to your **existing Compose project**, adjusting the `build.context` path to be relative to that Compose file (not to the repository root):

```yaml
services:
  dashboard:
    build:
      context: ../../dashboard
    container_name: youtube-dashboard
    environment:
      SPARK_THRIFT_HOST: youtube-spark
      SPARK_THRIFT_PORT: "10000"
      SPARK_THRIFT_USER: spark
    ports:
      - "8503:8501"
    restart: unless-stopped
```

Do not paste this block into a different compose file without checking the `context`, Compose networking and `services` nesting. If your dashboard already uses 8502, 8503 avoids a collision. If `youtube-spark` is not resolvable within the same Docker network, use the **Spark service name** as the host, or attach the dashboard to the network Spark is on.

```powershell
# From the compose directory:
docker compose up -d --build dashboard
docker logs -f youtube-dashboard
```

Browse to `http://localhost:8503`.

## C. Local Windows run, if Thrift port is published to localhost

```powershell
cd dashboard
uv venv
uv pip install -r requirements.txt
$env:SPARK_THRIFT_HOST="localhost"
$env:SPARK_THRIFT_PORT="10000"
uv run streamlit run app.py
```

`localhost:10000` only works if the Spark container publishes that port. Prefer Compose networking.

## Data definitions and caveats

- A date range is based on **publication date** or the last Silver video `ingested_at`, not a view history.
- All video counters represent cumulative values observed during ingestion.
- Filtering a publication month does **not** show views earned in that month.
- Gold `computed_at` is batch freshness, **not** real-time service health.
- The dashboard queries Gold directly, and may show previous Gold results until a Gold rebuild.
- Gold channel and monthly aggregate tables are exposed in Data Explorer, while filtered summaries are recomputed at video grain to avoid misleading filter behavior.
- No sentiment labels are fabricated; NLP page is a placeholder until a model is integrated.

## Attribution

Design direction inspired by Streamlit's Nimbus BI reference app:
https://github.com/streamlit/demos/tree/main/bi-dashboard

This is a new implementation, not an official Streamlit or Nimbus release.
