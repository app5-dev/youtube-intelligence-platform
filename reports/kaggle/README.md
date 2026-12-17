# YouTube comment sentiment evaluation

Import [video_sentiment.csv](video_sentiment.csv) into Power BI as UTF-8 CSV.
Use text for `video_id` and whole numbers for counts. Percentages already
range from 0 to 100. To summarize several videos, divide the sum of each
sentiment count by the sum of analyzed comments. Averaging percentages would
give a video with one comment as much weight as a video with hundreds.

This sample covers 43,956 comments across 5,917 video IDs. The source has
780 additional comments with `#NAME?` in the video ID field. Those comments
count toward model evaluation only. Of the usable videos, 4,393 have a single
comment. Show sample size alongside sentiment and filter small samples before
ranking videos.

## Interpreting the scores

[Overall metrics and confusion matrix](metrics.json) and
[metrics by detected language](metrics_by_language.csv) compare predictions
with automatic labels from Kaggle. The labels have no independent human
verification here. The model matched 54.47% of the labels. Predicting neutral
every time would match 51.06%. Macro F1 was 51.13% and negative precision
was 22.58%. Use these results for dashboard development and check a
human-labeled sample before interpreting audience sentiment.

The evaluation kept 44,736 of 45,005 rows after removing five blanks and
264 repeated comment IDs. Identical normalized texts reused one prediction.
Each retained ID contributed once to the scores. The confusion matrix uses
reference labels for rows and predictions for columns.

## Reproduce the report

Download [Akshat Mehta's YouTube Comments Dataset, version 1](https://www.kaggle.com/datasets/mehtaakshat/youtube-comments-data-sentiment-toxicity-spam/versions/1)
as `archive.zip` in the repository root. Run the following from that folder
in PowerShell with Docker Desktop running. This uses the Spark worker's
XLM-RoBERTa predictor directly on CPU. It does not require a Spark cluster,
HDFS, PostgreSQL or API credentials.

```powershell
docker build -f infrastructure/spark/Dockerfile.sentiment -t youtube-sentiment:dev infrastructure/spark
docker run --rm --entrypoint python3 -v "${PWD}:/project" -w /project -v youtube-eval-cache:/opt/spark/hf-cache youtube-sentiment:dev -m scripts.evaluate_comment_sentiment archive.zip --batch-size 32 --threads 3
```

The first run downloads about 1.1 GB of model weights. Rerun the same command
to resume from the local prediction cache. The script writes results to
`data/evaluation/`. The model revision and archive checksum are in
[metrics.json](metrics.json). Keep individual predictions and the cache local.

## Attribution

The CSV and JSON reports in this directory are derived from the linked
dataset by Akshat Mehta. We removed duplicate IDs and blank texts, scored
comments with [Cardiff NLP's XLM-RoBERTa](https://huggingface.co/cardiffnlp/twitter-xlm-roberta-base-sentiment),
and aggregated the predictions. These report files are shared under
[CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).
