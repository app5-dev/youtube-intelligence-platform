# YouTube Intelligence Platform

## Comment sentiment with Spark ML

For a Power BI demo, import the [per-video CSV](reports/kaggle/video_sentiment.csv).
The [evaluation notes](reports/kaggle/README.md) explain the sample, quality
limits and how to reproduce the results without a YouTube API key.

This batch job reads public YouTube comments, scores each nonblank comment
with [Cardiff NLP's multilingual XLM-RoBERTa](https://huggingface.co/cardiffnlp/twitter-xlm-roberta-base-sentiment),
and publishes an Iceberg table for dashboards. Run it separately from video
ingestion. The existing Kafka topic and consumer handle video batches only.

### First run

Run these PowerShell commands from the repository root with Docker Desktop
running in Linux container mode. Put `YOUTUBE_API_KEY=your_key` in the
git-ignored `.env` file. Enable YouTube Data API v3 for that key.
For a single public video, only the HDFS stack is required.

```powershell
docker compose -f infrastructure/hdfs/docker-compose.yml up -d
docker build -t youtube-ingestion:dev -f Dockerfile.ingestion .
docker compose -f infrastructure/spark/docker-compose.yml build sentiment
```

Once HDFS is ready, replace the example ID with the video's ID from its
YouTube URL. Start with one page of up to 100 top-level comments.

```powershell
$videoId = "VIDEO_ID"
docker run --rm --network youtube-hdfs_hdfs_network --env-file .env youtube-ingestion:dev python -m scripts.ingest_comments --video-id=$videoId --max-pages 1
docker compose -f infrastructure/spark/docker-compose.yml run --rm sentiment --batch-size 8
```

Run Spark after at least one page has been saved. The first inference run
downloads roughly 1.1 GB of weights from Hugging Face into a Docker volume.
Comment text stays in the local pipeline. Spark uses one local CPU worker by
default to limit memory use. Each concurrent Python worker needs its own
model copy. Lower `--batch-size` if long comments exhaust memory.

To collect comments from the ten most recently ingested videos on enabled
channels, use the existing PostgreSQL stack with its credentials in `.env`
and a populated `ingestion.ingested_videos` registry.

```powershell
docker compose -f infrastructure/ingestion/docker-compose.yml run --rm ingestion python -m scripts.ingest_comments --registered --limit-videos 10 --max-pages 2 --replies
docker compose -f infrastructure/spark/docker-compose.yml run --rm sentiment
```

- Repeat `--video-id` for multiple IDs. Omit `--max-pages` to fetch every
  top-level page. Omit `--limit-videos` with `--registered` to scan all enabled channels.
- `--replies` fetches **all** reply pages for each selected thread. This can
  increase quota usage considerably. Disabled comments are skipped. Other API
  failures stop the run and previously published pages remain available.
- Ingestion re-reads the selected pages, newest first. Repeated pages reuse
  their content hash. Run one writer at a time. Deletions on YouTube are not
  propagated. Protect comment text and plan retention before operating at scale.

### Data and interpretation

HDFS stores selected comment fields under `/youtube/bronze/comments` without
author profile fields. Spark scans those pages and keeps the latest observed
edit per ID. It skips unchanged text already scored with this model version.
The Spark ML pipeline uses a custom `Transformer` and `predict_batch_udf` to
batch inference on workers. The tokenizer truncates at 512 tokens.

| Iceberg table | Contents |
| --- | --- |
| `lakehouse.silver.comments` | One row per comment ID, video ID, optional parent, text, timestamps and text hash |
| `lakehouse.silver.comment_sentiment` | Winning label, confidence, three class scores, text hash, model version and scoring time |
| `lakehouse.gold.video_sentiment` | Counts, percentages, reply count and net sentiment per video with scored comments |

Use Spark SQL or an Iceberg-compatible query engine connected to the same
catalog. Join the existing video table on `video_id` for titles and channels.

```sql
SELECT video_id, analyzed_comments, replies,
       positive_pct, neutral_pct, negative_pct, net_sentiment
FROM lakehouse.gold.video_sentiment
ORDER BY analyzed_comments DESC;
```

Net sentiment equals 100 × (positive count − negative count) / analyzed
comments. Replies count toward the denominator when collected. Limited scans
may cover just a sample. These labels describe the tone of collected text,
which can include criticism of a video's subject or responses to other viewers.
Validate a labeled sample in your target languages before using scores for decisions.

### Verification

Run the unit tests in the project's Python environment. The Spark integration
test uses a temporary local warehouse and deterministic scores. Append
`--real-model` to the last command to also test the pinned checkpoint.

```powershell
python -m unittest discover -s test/unit -v
docker compose -f infrastructure/spark/docker-compose.yml run --rm --entrypoint /opt/spark/bin/spark-submit sentiment --master "local[1]" /opt/spark/tests/test_comment_sentiment.py
```
