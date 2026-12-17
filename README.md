# YouTube Intelligence Platform

Compare video reach, engagement and comment sentiment across YouTube channels. The platform collects public data with the YouTube Data API, processes video batches with Spark and Iceberg, and classifies comments with multilingual XLM-RoBERTa.

**[Download the Power BI report](https://github.com/app5-dev/youtube-intelligence-platform/raw/refs/heads/main/powerbi/Audience.pbix)** · [View the published data](powerbi/snapshot.json) · [Run the Spark ML pipeline](docs/spark-sentiment.md)

Open `Audience.pbix` in Power BI Desktop on Windows. All three pages include data. Viewing the report requires no API key, database, model download or running containers.

## Report walkthrough

### 01 · Channel performance

The 60 uploads in the **17 December 2026** snapshot had **20,353,667 views** and **153,659 likes** at collection time. Google for Developers had the most views. NASA had the highest likes per 1,000 views. Select a channel bar to inspect its uploads. Each channel contributes 20 videos, so the publication dates and time available to accumulate views differ.

![Power BI overview with views, likes per 1,000 views and most viewed uploads](docs/screenshots/overview.png)

### 02 · Comment sentiment

XLM-RoBERTa classified **1,522 top-level comments** from 41 videos. Select a channel to see the distribution across its videos. The coverage table shows how many uploads contributed comments.

| Channel | Videos sampled | Positive | Neutral | Negative | Scored | Net (pp) |
|---|---:|---:|---:|---:|---:|---:|
| Google for Developers | 20 of 20 | 359 | 272 | 236 | 867 | +14.2 |
| TED | 20 of 20 | 133 | 153 | 308 | 594 | −29.5 |
| NASA | 1 of 20 | 25 | 16 | 20 | 61 | +8.2 |
| **All channels** | **41 of 60** | **517** | **441** | **564** | **1,522** | **−3.1** |

Net sentiment is positive share minus negative share, in percentage points. Each comment has equal weight. NASA disabled comments on 19 of the 20 uploads, so its entire sentiment result comes from **one video**.

![Power BI sentiment page with class shares, channel coverage and per-video scores](docs/screenshots/sentiment.png)

### 03 · Video explorer

Filter by channel and comment availability, then select an upload to see its results. **Score below 0.60** is the percentage of comments whose highest predicted class probability was below 0.60. In this sample, 536 comments (35.2%) met that condition. Blank sentiment means there were no scored comments.

![Power BI video explorer with channel and status filters and per-video class counts](docs/screenshots/videos.png)

### How to interpret the sample

- The collector read the first uploads playlist page for each [enabled channel](config/channels.yml), sorted by publication time and selected up to 20 videos, excluding live and upcoming broadcasts.
- For each video it requested up to two pages of 100 recent top-level comments, newest first. It excluded replies and blank text and deduplicated by comment ID. YouTube's reported comment total can differ from the sample.
- The [Cardiff NLP model](https://huggingface.co/cardiffnlp/twitter-xlm-roberta-base-sentiment) predicts the tone of the text. A negative comment may criticize the subject of a video. These comments have no human labels, so the report cannot estimate accuracy or F1.
- Views and likes are cumulative public counts at collection. The report uses the sum of likes divided by the sum of views, multiplied by 1,000. Refreshing in Desktop reloads the embedded snapshot. A new collection is required to update the figures.

## Data architecture

```mermaid
flowchart LR
    API[YouTube Data API] --> V[Python video ingestion]
    V --> H[HDFS video batches]
    V --> P[PostgreSQL registry and outbox]
    P --> K[Kafka batch notifications]
    K --> S[Spark video processing]
    H --> S
    S --> I[Iceberg Silver videos]
    API --> C[Python comment ingestion]
    C --> B[HDFS comment pages]
    B --> M[Spark ML and XLM-RoBERTa]
    M --> T[Iceberg Silver comments and scores]
    T --> G[Iceberg Gold video sentiment]
    API --> R[Local snapshot and XLM-RoBERTa]
    R --> A[Per-video aggregates]
    A --> BI[Power BI]
```

**Video pipeline.** [Daily ingestion](scripts/run_daily_ingestion_postgres.py) discovers uploads and writes raw batches to HDFS Bronze. PostgreSQL tracks discovery, pending work, batch locations and outbox events. The [publisher](scripts/run_outbox_publisher.py) sends batch references to Kafka. The [consumer](scripts/transformation/run_kafka_silver_consumer.py) claims one batch, runs Spark and records completion before committing the offset. The merge into `lakehouse.silver.videos` inserts unseen video IDs. Replaying a batch preserves existing rows and their original counts.

**Comment pipeline.** [Comment ingestion](scripts/ingest_comments.py) runs independently of the video topic. The [Spark ML job](scripts/transformation/run_comment_sentiment.py) deduplicates comments and uses a custom Transformer with batched worker inference. Iceberg stores comments and predictions in Silver. The Gold table `lakehouse.gold.video_sentiment` contains per-video aggregates that can be joined to Silver videos on `video_id`. See the [Docker commands, table schemas and test procedure](docs/spark-sentiment.md).

**Power BI snapshot.** The published report used the [local collector](scripts/dashboard_snapshot.py) and the [same pinned predictor](src/youtube_intelligence_platform/transformation/xlm_roberta.py) as Spark workers, running directly on CPU. This path is independent of the lakehouse. The Power BI model contains one row per video, with public video metadata and aggregate scores. Raw comments and author profiles are excluded.

## Rebuild the report with new data

Run from the repository root in PowerShell with Python 3.13 and Power BI Desktop. Close the report before regenerating its source files.

1. Edit [config/channels.yml](config/channels.yml). Enable YouTube Data API v3 for your own key and put `YOUTUBE_API_KEY` in a local `.env` file at the repository root.
2. Install the snapshot dependencies and run both stages. The first scoring run downloads approximately 1.1 GB of model weights. Later runs reuse the local model cache.

```powershell
py -3.13 -m venv .venv
$python = ".\.venv\Scripts\python.exe"
& $python -m pip install requests python-dotenv PyYAML "transformers==4.57.3" "sentencepiece==0.2.1"
& $python -m pip install --index-url https://download.pytorch.org/whl/cpu "torch==2.8.0"
& $python -m scripts.dashboard_snapshot collect --videos 20 --pages 2
& $python -m scripts.dashboard_snapshot score
& $python -m unittest discover -s test/unit -v
```

3. Open [powerbi/Audience.pbip](powerbi/Audience.pbip) alongside its report and semantic model folders. Choose **Home → Refresh** to populate the model on a fresh checkout. Confirm the snapshot date, coverage and comment totals.
4. Use **File → Save As → Power BI file (.pbix)** to update the standalone report. The script updates the JSON, model and page dates. The exported file and README screenshots are separate release artifacts.

The collection stage writes comment text to `data/youtube-report/videos.json` on this machine. Keep that file private and remove it when it is no longer needed. The scoring stage can be retried without another API request. Check exported files for local metadata before sharing. Git ignores local settings, caches, credentials and unrelated Power BI exports.

## Repository guide

| Directory | Purpose |
|---|---|
| [config](config/) | Channel handles, categories and enablement |
| [src](src/youtube_intelligence_platform/) | API client, ingestion state, storage, transformations and model inference |
| [scripts](scripts/) | Batch commands, backfills, outbox publisher and report builder |
| [infrastructure](infrastructure/) | HDFS, Kafka, ingestion and Spark Docker environments |
| [sql](sql/) | PostgreSQL registry, batch catalog, discovery, outbox and processing leases |
| [powerbi](powerbi/) | Standalone report, editable Power BI project and public snapshot |
| [test](test/) | Unit tests and integration checks |

For the full video pipeline, start PostgreSQL with the [root Compose file](docker-compose.yml) using project name `youtube-intelligence-platform` so the other stacks can join its network. On a new database apply SQL scripts 001–005 and 007 in order. Script 006 is a historical TED backfill. Register enabled channels in `ingestion.channels` and create the Kafka topic `youtube.bronze.video-batches.v1` before running ingestion and the consumer.

The bundled Power BI base theme comes from [Microsoft Fabric samples](https://github.com/microsoft/fabric-samples) under the [MIT license](docs/microsoft-fabric-samples-LICENSE.txt).
