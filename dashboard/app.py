"""YouTube Intelligence dashboard: Nimbus-inspired, backed by live Iceberg Gold SQL.

Run with `streamlit run app.py`. Configure Spark Thrift Server using environment
variables documented in README.md. No fabricated metrics or synthetic records.
"""
from __future__ import annotations

import os
from datetime import date, timedelta

import altair as alt
import pandas as pd
import streamlit as st
from pyhive import hive

st.set_page_config(page_title="YouTube Intelligence | Analytics", page_icon="▶️", layout="wide", initial_sidebar_state="expanded")

PRIMARY = "#776BEB"
SECONDARY = "#35C4AE"
RED = "#EF5964"

st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&display=swap');
html,body,[class*="css"],button,input {font-family:'DM Sans',sans-serif;}
.block-container {padding-top:1.8rem;padding-bottom:3rem;max-width:1540px;}
[data-testid="stSidebar"] {border-right:1px solid rgba(150,150,170,.14);}
[data-testid="stMetric"] {border:1px solid rgba(150,150,170,.20);border-radius:16px;padding:16px 20px;background:rgba(125,115,185,.055);}
[data-testid="stMetricLabel"] {font-size:.84rem;}
[data-testid="stMetricValue"] {font-weight:750;letter-spacing:-.04em;}
.dashboard-eyebrow {font-size:.72rem;letter-spacing:.13em;text-transform:uppercase;color:#9A91C6;font-weight:800;}
.header-sub {color:#888A9B;font-size:.91rem;margin-top:-7px;margin-bottom:1.3rem;}
.section-eyebrow {margin:1.4rem 0 .5rem;color:#8d8f9e;font-weight:700;font-size:.79rem;letter-spacing:.07em;text-transform:uppercase;}
[data-testid="stDataFrame"] {border-radius:12px;overflow:hidden;}
</style>
""", unsafe_allow_html=True)

TABLES = {
    "video": "lakehouse.gold.video_metrics",
    "channel": "lakehouse.gold.channel_metrics",
    "monthly": "lakehouse.gold.channel_monthly_metrics",
}


@st.cache_data(ttl=90, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    """Execute a read-only SELECT against Spark Thrift Server and return columns."""
    if not sql.lstrip().lower().startswith(("select", "with", "show", "describe")):
        raise ValueError("Only read-only SQL is allowed from the dashboard")
    connection = hive.Connection(
        host=os.getenv("SPARK_THRIFT_HOST", "youtube-spark"),
        port=int(os.getenv("SPARK_THRIFT_PORT", "10000")),
        username=os.getenv("SPARK_THRIFT_USER", "spark"),
        auth="NOSASL",
    )
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            names = [item[0].split(".")[-1] for item in (cursor.description or [])]
            return pd.DataFrame(cursor.fetchall(), columns=names)
        finally:
            cursor.close()
    finally:
        connection.close()


def safe_sql_text(value: str) -> str:
    """Escape single quotes for values selected from trusted DB columns."""
    return str(value).replace("'", "''")


def fmt(value, suffix: str = "") -> str:
    """Format a metric; never convert unknown values to zero."""
    if value is None or pd.isna(value):
        return "N/A"
    try:
        value = float(value)
        if abs(value) >= 1_000_000:
            return f"{value / 1_000_000:,.2f}M{suffix}"
        if abs(value) >= 1_000:
            return f"{value / 1_000:,.1f}K{suffix}"
        return f"{value:,.0f}{suffix}"
    except (TypeError, ValueError):
        return str(value)


def num(frame: pd.DataFrame, field: str) -> float:
    """Return the sum of observed non-null counters."""
    if frame.empty or field not in frame:
        return 0.0
    return float(pd.to_numeric(frame[field], errors="coerce").sum())


def heading(title: str, description: str):
    """Render a consistent, accessible page heading."""
    st.markdown('<div class="dashboard-eyebrow">YouTube Intelligence / Analytics</div>', unsafe_allow_html=True)
    st.title(title)
    st.markdown(f'<div class="header-sub">{description}</div>', unsafe_allow_html=True)


def metric_row(frame: pd.DataFrame):
    """Render metrics from the current filtered video-level dataset."""
    c = st.columns(4)
    specs = [
        ("Videos analyzed", fmt(len(frame)), "Videos in selected period"),
        ("Total views", fmt(num(frame, "view_count")), "Current cumulative counts"),
        ("Total likes", fmt(num(frame, "like_count")), "Current cumulative counts"),
        ("Comments ingested", fmt(num(frame, "ingested_top_level_comments")), "Top-level, in Silver"),
    ]
    for column, (label, value, help_text) in zip(c, specs):
        column.metric(label, value, help=help_text)


def plot_bar(frame: pd.DataFrame, category: str, value: str, title: str, horizontal: bool = True):
    """Draw Nimbus-style ranking charts with proper quantitative encodings."""
    if frame.empty:
        st.info("Aucune donnée pour les filtres sélectionnés.")
        return
    source = frame.copy()
    source[value] = pd.to_numeric(source[value], errors="coerce")
    source = source.dropna(subset=[value])
    if source.empty:
        st.info("La métrique est indisponible pour cette sélection.")
        return
    if horizontal:
        chart = alt.Chart(source).mark_bar(cornerRadiusEnd=5, color=PRIMARY).encode(
            y=alt.Y(f"{category}:N", sort="-x", title=None),
            x=alt.X(f"{value}:Q", title=None),
            tooltip=[alt.Tooltip(category, type="nominal"), alt.Tooltip(value, type="quantitative", format=",.2f")],
        )
    else:
        chart = alt.Chart(source).mark_bar(cornerRadiusEnd=5, color=PRIMARY).encode(
            x=alt.X(f"{category}:N", sort=None, title=None),
            y=alt.Y(f"{value}:Q", title=None),
            tooltip=[alt.Tooltip(category, type="nominal"), alt.Tooltip(value, type="quantitative", format=",.2f")],
        )
    st.subheader(title)
    st.altair_chart(chart.properties(height=320), use_container_width=True)


# Global navigation and filters, applied identically on each analytics page.
with st.sidebar:
    st.markdown("## ▶ YouTube Intelligence")
    st.caption("ANALYTICS & PLATFORM MONITORING")
    st.divider()
    page = st.radio("Workspace", ["Overview", "Video Analytics", "Channel Analytics", "Monthly Cohorts", "Platform Health", "Sentiment Intelligence", "Data Explorer"], label_visibility="collapsed")
    st.divider()
    st.markdown("**Global filters**")
    range_mode = st.selectbox("Date range", ["All time", "Last 7 days", "Last 30 days", "Last 90 days", "Last 12 months", "Custom"], index=0)
    date_dimension = st.selectbox("Date dimension", ["Publication date", "Ingestion date"], help="Publication date is usually preferred for content analysis.")
    today = date.today()
    selection = ()
    if range_mode == "Custom":
        selection = st.date_input("Choose period", (today - timedelta(days=365), today))
    st.caption("All dates are UTC. Filters select videos, not the dates when views were accrued.")
    st.divider()
    if st.button("↻ Refresh data", use_container_width=True):
        query.clear()
        st.rerun()

try:
    channels_df = query(f"SELECT DISTINCT channel_id, channel_title FROM {TABLES['video']} ORDER BY channel_title")
    if channels_df.empty:
        st.warning("Gold is accessible, but contains no video rows.")
        st.stop()
except Exception as exc:
    heading("Connection unavailable", "The dashboard requires a running Spark Thrift Server with the lakehouse catalog enabled.")
    st.error(f"Unable to reach Spark SQL: {exc}")
    st.code("SPARK_THRIFT_HOST=youtube-spark\nSPARK_THRIFT_PORT=10000", language="bash")
    st.info("No placeholder data is displayed. See README.md for setup and diagnostics.")
    st.stop()

with st.sidebar:
    choices = ["All channels"] + list(channels_df["channel_title"].dropna().unique())
    chosen_channel = st.selectbox("Channel", choices)

predicates = []
if chosen_channel != "All channels":
    predicates.append(f"channel_title = '{safe_sql_text(chosen_channel)}'")
column = "published_at" if date_dimension == "Publication date" else "source_video_ingested_at"
if range_mode in {"Last 7 days", "Last 30 days", "Last 90 days", "Last 12 months"}:
    days = {"Last 7 days": 7, "Last 30 days": 30, "Last 90 days": 90, "Last 12 months": 365}[range_mode]
    predicates.append(f"{column} >= TIMESTAMP '{(today - timedelta(days=days)).isoformat()} 00:00:00'")
    predicates.append(f"{column} < TIMESTAMP '{(today + timedelta(days=1)).isoformat()} 00:00:00'")
elif range_mode == "Custom":
    if len(selection) != 2:
        st.info("Choisis une date de début et une date de fin.")
        st.stop()
    start, end = selection
    if start > end:
        st.error("La date de début doit précéder la date de fin.")
        st.stop()
    predicates.append(f"{column} >= TIMESTAMP '{start.isoformat()} 00:00:00'")
    predicates.append(f"{column} < TIMESTAMP '{(end + timedelta(days=1)).isoformat()} 00:00:00'")
where = "WHERE " + " AND ".join(predicates) if predicates else ""

try:
    videos = query(f"SELECT * FROM {TABLES['video']} {where}")
except Exception as exc:
    st.error(f"Gold query failed: {exc}")
    st.stop()

if page == "Overview":
    heading("Performance overview", "A consolidated, current snapshot of YouTube content performance.")
    metric_row(videos)
    st.caption("Views and likes are cumulative observations, not views gained during the selected range.")
    left, right = st.columns([1.3, 1])
    with left:
        summary = videos.groupby("channel_title", dropna=False).agg(views=("view_count", "sum"), videos=("video_id", "count")).reset_index()
        plot_bar(summary, "channel_title", "views", "Views by channel")
    with right:
        top = videos.sort_values("view_count", ascending=False).head(7)[["title", "view_count"]].copy()
        top["video"] = top["title"].fillna("Untitled").str.slice(0, 44)
        plot_bar(top, "video", "view_count", "Top videos")
    st.markdown('<div class="section-eyebrow">Data completeness</div>', unsafe_allow_html=True)
    a, b, c = st.columns(3)
    a.metric("Videos with comment count", f"{videos['youtube_comment_count'].notna().sum()} / {len(videos)}")
    b.metric("Videos with views count", f"{videos['view_count'].notna().sum()} / {len(videos)}")
    c.metric("Videos with engagement rate", f"{videos['engagement_rate_pct'].notna().sum()} / {len(videos)}")

elif page == "Video Analytics":
    heading("Video intelligence", "Rank, search and compare performance across individual videos.")
    metric_row(videos)
    sort_choice = st.selectbox("Rank by", ["view_count", "like_count", "engagement_rate_pct", "average_views_per_day_since_publication"])
    search = st.text_input("Search title or video ID", placeholder="Search videos...")
    filtered = videos
    if search:
        match = videos["title"].fillna("").str.contains(search, case=False, regex=False) | videos["video_id"].fillna("").str.contains(search, case=False, regex=False)
        filtered = videos.loc[match]
    st.dataframe(filtered.sort_values(sort_choice, ascending=False)[["title", "channel_title", "published_at", "view_count", "like_count", "youtube_comment_count", "ingested_top_level_comments", "engagement_rate_pct", "video_id"]], use_container_width=True, hide_index=True)
    ranked = filtered.sort_values(sort_choice, ascending=False).head(12).copy()
    ranked["video"] = ranked["title"].fillna("Untitled").str.slice(0, 48)
    plot_bar(ranked, "video", sort_choice, "Video ranking")

elif page == "Channel Analytics":
    heading("Channel intelligence", "Compare channel KPIs from the videos included in your selection.")
    metric_row(videos)
    st.info("The global filters recompute channel totals from filtered video rows. The published Gold channel aggregates represent the unfiltered full sample.")
    group = videos.groupby("channel_title", dropna=False).agg(videos_analyzed=("video_id", "count"), total_views=("view_count", "sum"), total_likes=("like_count", "sum"), ingested_comments=("ingested_top_level_comments", "sum"), videos_with_complete_engagement=("engagement_rate_pct", "count")).reset_index()
    st.dataframe(group, hide_index=True, use_container_width=True)
    plot_bar(group, "channel_title", "total_views", "Channel reach")
    if chosen_channel == "All channels" and range_mode == "All time":
        with st.expander("Published Gold channel metrics (full dataset)"):
            st.dataframe(query(f"SELECT * FROM {TABLES['channel']}"), hide_index=True, use_container_width=True)

elif page == "Monthly Cohorts":
    heading("Publication cohorts", "Current cumulative performance of videos grouped by their publication month.")
    if videos.empty:
        st.info("No published videos match the filters.")
    else:
        cohort = videos.copy()
        cohort["publication_month"] = pd.to_datetime(cohort["published_at"], errors="coerce").dt.strftime("%Y-%m")
        cohort = cohort.dropna(subset=["publication_month"])
        monthly = cohort.groupby("publication_month", as_index=False).agg(videos_analyzed=("video_id", "count"), total_views=("view_count", "sum"), total_likes=("like_count", "sum"))
        st.caption("This is NOT a month-by-month history of views. Totals are current observed counters for publication cohorts.")
        plot_bar(monthly, "publication_month", "total_views", "Cumulative views by publication cohort", horizontal=False)
        st.dataframe(monthly, hide_index=True, use_container_width=True)

elif page == "Platform Health":
    heading("Platform health", "Read-only Gold data-quality and freshness checks; infrastructure probes are a separate integration.")
    # Health must operate over ALL source data, irrespective of UI content filters.
    raw = query(f"SELECT COUNT(*) AS video_rows, COUNT(DISTINCT video_id) AS unique_videos, SUM(CASE WHEN view_count IS NULL THEN 1 ELSE 0 END) AS missing_views, SUM(CASE WHEN youtube_comment_count IS NULL THEN 1 ELSE 0 END) AS missing_comment_counts, SUM(CASE WHEN view_count = 0 THEN 1 ELSE 0 END) AS zero_view_videos, MAX(computed_at) AS gold_last_computed_at FROM {TABLES['video']}")
    gold = raw.iloc[0]
    cols = st.columns(4)
    cols[0].metric("Gold video rows", fmt(gold["video_rows"]))
    cols[1].metric("Duplicate video IDs", fmt(int(gold["video_rows"]) - int(gold["unique_videos"])))
    cols[2].metric("Missing comment counters", fmt(gold["missing_comment_counts"]))
    cols[3].metric("Zero-view videos", fmt(gold["zero_view_videos"]))
    st.subheader("Data freshness")
    st.write("**Gold computed_at (UTC):**", gold["gold_last_computed_at"])
    st.write("**Missing view counters:**", fmt(gold["missing_views"]))
    st.caption("computed_at is the analytical build timestamp, not a heartbeat or proof that Kafka/HDFS is currently healthy.")
    st.subheader("Service observability")
    st.warning("Kafka consumer lag, PostgreSQL failed batches, HDFS capacity and Spark executor health are not instrumented in this MVP. Status: NOT MONITORED (not HEALTHY).")
    with st.expander("Physical Iceberg tables"):
        for key, table in TABLES.items():
            try:
                count = query(f"SELECT COUNT(*) AS n FROM {table}").iloc[0]["n"]
                st.write(f"`{table}` — {count} rows")
            except Exception as exc:
                st.error(f"{table}: {exc}")

elif page == "Sentiment Intelligence":
    heading("Sentiment intelligence", "Prepared for model inference over Silver comments.")
    st.info("Sentiment predictions are not available yet. The dashboard will show coverage, model version and positive / neutral / negative distributions after your NLP pipeline is integrated.")
    st.metric("Currently ingested top-level comments", fmt(num(videos, "ingested_top_level_comments")))

elif page == "Data Explorer":
    heading("Data explorer", "Inspect the current filtered Gold sample, without direct HDFS file browsing.")
    target = st.selectbox("Table", ["Filtered video_metrics", "All channel_metrics", "All channel_monthly_metrics"])
    if target == "Filtered video_metrics":
        frame = videos
    elif target == "All channel_metrics":
        frame = query(f"SELECT * FROM {TABLES['channel']}")
    else:
        frame = query(f"SELECT * FROM {TABLES['monthly']}")
    st.dataframe(frame, use_container_width=True, hide_index=True)
    st.download_button("Download CSV", frame.to_csv(index=False).encode("utf-8"), file_name="youtube_gold_export.csv", mime="text/csv")

st.divider()
st.caption("YouTube Intelligence · HDFS / Iceberg Gold · Live Spark SQL · No synthetic metrics")
