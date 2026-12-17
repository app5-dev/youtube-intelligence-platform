"""Nimbus-inspired YouTube Intelligence dashboard backed by real Iceberg Gold tables.

The application intentionally performs only read-only Spark SQL queries. Health
statuses are not inferred from the existence of historical records.
"""
from __future__ import annotations

import html
import os
import re
from datetime import date, datetime, timedelta, timezone

import altair as alt
import pandas as pd
import streamlit as st
from pyhive import hive

st.set_page_config(
    page_title="YouTube Intelligence | Analytics",
    page_icon="▶",
    layout="wide",
    initial_sidebar_state="expanded",
    menu_items={"About": "YouTube Intelligence · Real-data Iceberg Gold analytics"},
)

PURPLE = "#9181FF"
PURPLE_BRIGHT = "#A99DFF"
CYAN = "#47D7CE"
PINK = "#FE6F93"
TEXT = "#F3F3FA"
MUTED = "#9294AB"
BG = "#0C0D18"
GRID = "#292B42"
TABLES = {
    "video": "lakehouse.gold.video_metrics",
    "channel": "lakehouse.gold.channel_metrics",
    "monthly": "lakehouse.gold.channel_monthly_metrics",
}
NAV = ["Overview", "Video Analytics", "Channel Analytics", "Monthly Cohorts", "Platform Health", "Sentiment Intelligence", "Data Explorer"]

# Styling is deliberately component-oriented: the CSS only skins native
# Streamlit widgets; data and functionality remain managed by Streamlit.
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&family=Manrope:wght@400;500;600;700;800&family=Material+Symbols+Rounded&display=swap');
:root {--canvas:#0c0d18;--surface:#151627;--surface2:#1b1c30;--border:#2b2d44;--muted:#989ab2;--accent:#9181ff;}
html, body, [class*="st-"], [data-testid="stApp"], p, button, input {font-family:'DM Sans',sans-serif;}
[data-testid="stAppViewContainer"] {background:radial-gradient(ellipse 720px 350px at 80% -10%,rgba(112,91,216,.12),transparent 70%),#0c0d18;}
[data-testid="stHeader"] {background:transparent;}
[data-testid="stToolbar"] {visibility:hidden;}
[data-testid="stDecoration"] {display:none;}
#MainMenu, footer, [data-testid="stStatusWidget"] {visibility:hidden;}
.block-container {padding:1.85rem 2.2rem 3rem;max-width:1600px;}
[data-testid="stSidebar"] {background:linear-gradient(180deg,#161729,#121323 65%,#111222);border-right:1px solid #292b42;overflow-x:hidden !important;}
[data-testid="stSidebar"] > div {overflow-x:hidden !important;}
[data-testid="stSidebar"] [data-testid="stSidebarUserContent"] {overflow-x:hidden !important;}
[data-testid="stSidebar"] * {box-sizing:border-box;min-width:0;}
[data-testid="stSidebar"] [data-testid="stWidgetLabel"] {max-width:100%;}
/* Streamlit renders collapse arrows using Material Symbols; force its real icon font. */
[data-testid="stSidebarCollapseButton"] [data-testid="stIconMaterial"],
[data-testid="stSidebarCollapsedControl"] [data-testid="stIconMaterial"],
[data-testid="stSidebar"] [data-testid="stIconMaterial"] {
  font-family:'Material Symbols Rounded' !important;
  font-weight:normal !important;
  font-style:normal !important;
  font-size:22px !important;
  line-height:1 !important;
  letter-spacing:normal !important;
  white-space:nowrap;
  font-feature-settings:'liga';
}
/* In restricted network environments, hide the verbose glyph name when the
   font fails to load and provide a compact visual fallback on the button. */
[data-testid="stSidebarCollapseButton"] button {width:36px;max-width:36px;overflow:hidden;position:relative;}
[data-testid="stSidebarCollapseButton"] button span {display:none !important;}
[data-testid="stSidebarCollapseButton"] button::after {content:"❮";position:absolute;inset:0;display:grid;place-items:center;color:#B4ADD9;font:700 15px/1 'DM Sans',sans-serif;}
[data-testid="stSidebarCollapsedControl"] button span {display:none !important;}
[data-testid="stSidebarCollapsedControl"] button::after {content:"❯";color:#B4ADD9;font:700 15px/1 'DM Sans',sans-serif;}
[data-testid="stSidebar"] [data-testid="stSidebarUserContent"] [data-testid="stSelectbox"] {max-width:100%;}
[data-testid="stSidebar"] [data-testid="stDateInput"] {max-width:100%;}
[data-testid="stSidebar"] [data-testid="stDateInput"] input {min-width:0;font-size:.79rem;}

[data-testid="stSidebar"] [data-testid="stSidebarUserContent"] {padding:1.5rem .85rem 2rem;}
[data-testid="stSidebar"] [data-testid="stWidgetLabel"] {color:#bfc0d4;font-size:.82rem;}
[data-testid="stSidebar"] [data-testid="stRadio"] label {border-radius:10px;padding:.27rem .35rem;}
[data-testid="stSidebar"] [data-testid="stRadio"] label:hover {background:#25263c;}
[data-testid="stSidebar"] hr {border-color:#303247;margin:1.3rem 0;}
[data-testid="stSidebar"] .stButton button {border:1px solid #3b3b5c;background:#202138;color:#dddafc;border-radius:10px;}
[data-testid="stSidebar"] .stSelectbox > div > div,[data-testid="stSidebar"] [data-testid="stDateInput"] > div > div {background-color:#1b1d31;border-color:#3a3c54;}
[data-testid="stMetric"] {border:1px solid #2b2d44;background:#171827;border-radius:16px;padding:19px 20px;}
[data-testid="stMetricValue"] {color:#f3f3fa;font-weight:800;letter-spacing:-.04em;}
[data-testid="stMetricLabel"] {color:#a5a5bd;}
[data-testid="stDataFrame"] {border:1px solid #30314a;border-radius:14px;overflow:hidden;}
[data-testid="stAlert"] {border-radius:13px;}
h1,h2,h3 {font-family:'Manrope',sans-serif;letter-spacing:-.04em;}
h2 {font-size:1.32rem !important;}
.stTabs [data-baseweb="tab-list"] {gap:14px;}
.stTabs [data-baseweb="tab"] {font-weight:600;}
.hero {background:linear-gradient(109deg,rgba(100,81,203,.16),rgba(61,59,115,.08) 48%,rgba(42,163,166,.06));border:1px solid #333050;border-radius:20px;padding:26px 30px 23px;margin-bottom:18px;}
.hero .kicker {font-size:.69rem;color:#afa5ff;text-transform:uppercase;letter-spacing:.19em;font-weight:800;margin-bottom:10px;}
.hero h1 {font-size:2rem;line-height:1.2;margin:0;color:#f7f6ff;font-weight:800;}
.hero p {font-size:.91rem;line-height:1.65;color:#aaaac1;margin:9px 0 0;}
.kpi {position:relative;min-height:154px;border:1px solid #303148;background:linear-gradient(150deg,#1b1b2e,#151627);border-radius:17px;padding:18px 19px 14px;overflow:hidden;margin-bottom:.3rem;}
.kpi:before {position:absolute;content:"";height:3px;left:20px;right:70%;top:0;background:var(--kpi-accent,#9181ff);border-radius:0 0 5px 5px;}
.kpi .label {font-size:.79rem;color:#a4a4bd;font-weight:600;}
.kpi .icon {float:right;padding:7px 10px;border:1px solid #343450;border-radius:10px;background:#22223b;color:var(--kpi-accent,#9181ff);font-size:1rem;}
.kpi .value {font-family:Manrope,sans-serif;font-size:1.85rem;line-height:1.18;margin:19px 0 8px;letter-spacing:-.05em;font-weight:800;color:#fbfaff;}
.kpi .hint {font-size:.72rem;color:#8a8ca7;}
.panel-title {display:flex;gap:10px;align-items:center;color:#f5f4ff;font-family:Manrope,sans-serif;font-size:1.08rem;font-weight:750;margin:0 0 4px;}
.panel-caption {color:#9192ad;font-size:.78rem;margin-bottom:12px;}
.section-cap {color:#bdb2ff;text-transform:uppercase;letter-spacing:.13em;font-size:.7rem;font-weight:800;margin:22px 0 10px;}
.section-line {height:1px;background:#2a2c43;margin:12px 0 20px;}
.brand {display:flex;gap:11px;align-items:center;padding:6px 5px 8px;}
.brand-logo {display:grid;place-items:center;width:38px;height:38px;border-radius:12px;background:linear-gradient(135deg,#8569ff,#af77ff);box-shadow:0 4px 24px rgba(148,115,255,.2);color:white;font-size:1.17rem;font-weight:900;}
.brand strong {display:block;color:#faf9ff;font-family:Manrope,sans-serif;font-size:.96rem;letter-spacing:-.045em;}
.brand small {color:#898da6;letter-spacing:.1em;font-size:.59rem;font-weight:800;}
.nav-title {color:#797f9c;font-size:.69rem;letter-spacing:.12em;text-transform:uppercase;font-weight:800;margin:1.2rem .25rem .45rem;}
.indicator {display:inline-block;border-radius:50%;width:8px;height:8px;margin-right:8px;background:#4bd4b7;box-shadow:0 0 0 3px rgba(75,212,183,.1);}
.meta-row {font-size:.74rem;color:#8d91ac;line-height:1.8;}
.filter-summary {margin:0 0 16px;padding:10px 14px;border:1px solid #303248;background:#161829;border-radius:12px;color:#aeb0ca;font-size:.77rem;}
.filter-summary strong {color:#ddd9ff;}
.no-results {margin:12px 0 22px;padding:23px;border:1px dashed #514b76;background:#1a1930;border-radius:17px;}
.no-results h3 {font-size:1.04rem;margin:0 0 8px;color:#f6f4ff;}
.no-results p {font-size:.84rem;color:#afb0ca;margin:0;}
.footer-meta {margin-top:1.25rem;color:#8589a6;font-size:.71rem;letter-spacing:.03em;}
.note {font-size:.78rem;color:#999bb3;margin:6px 0 15px;}
.empty {padding:30px 25px;border:1px dashed #484562;border-radius:15px;background:#161727;color:#c2bed9;text-align:center;}
.small-chip {display:inline-block;background:#24223b;color:#bcafff;border:1px solid #3c355f;border-radius:50px;font-size:.69rem;padding:5px 10px;font-weight:700;}
.stat-row {display:flex;justify-content:space-between;gap:12px;background:#191a2e;border:1px solid #2c2d45;border-radius:12px;padding:14px 17px;margin-bottom:10px;}
.stat-row span {color:#aaaac4;font-size:.8rem}.stat-row strong {color:#f5f3ff;font-weight:750;font-size:.84rem;}
@media(max-width:1000px){.block-container{padding:1.25rem 1.1rem 2rem;}.hero{padding:20px 18px;}.hero h1{font-size:1.6rem;}.kpi .value{font-size:1.45rem;}}
</style>
""", unsafe_allow_html=True)


@st.cache_data(ttl=90, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    """Execute read-only SQL via PyHive and preserve actual column names."""
    if not re.match(r"^\s*(select|with|show|describe)\b", sql, re.IGNORECASE):
        raise ValueError("Only read-only SQL is permitted")
    connection = hive.Connection(
        host=os.getenv("SPARK_THRIFT_HOST", "youtube-spark"),
        port=int(os.getenv("SPARK_THRIFT_PORT", "10000")),
        username=os.getenv("SPARK_THRIFT_USER", "spark"), auth="NOSASL",
    )
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            cols = [item[0].split(".")[-1] for item in (cursor.description or [])]
            return pd.DataFrame(cursor.fetchall(), columns=cols)
        finally:
            cursor.close()
    finally:
        connection.close()


def escape(value: object) -> str:
    """Escape interpolated content before adding it to HTML widgets."""
    return html.escape(str(value), quote=True)


def fmt(value: object, compact: bool = True) -> str:
    """Format real numeric values without replacing missing counters with zero."""
    if value is None or pd.isna(value):
        return "N/A"
    try:
        n = float(value)
    except (ValueError, TypeError):
        return str(value)
    if compact and abs(n) >= 1e6:
        return f"{n / 1e6:,.2f}M"
    if compact and abs(n) >= 1e3:
        return f"{n / 1e3:,.1f}K"
    return f"{n:,.0f}"


def total(df: pd.DataFrame, name: str) -> float:
    """Aggregate available values for a displayed total."""
    if name not in df or df.empty:
        return 0.0
    return float(pd.to_numeric(df[name], errors="coerce").sum(min_count=1)) if df[name].notna().any() else 0.0


def hero(title: str, description: str, kicker: str = "ANALYTICS WORKSPACE") -> None:
    """Render a premium page intro shared across navigation sections."""
    st.markdown(f'<div class="hero"><div class="kicker">{escape(kicker)}</div><h1>{escape(title)}</h1><p>{escape(description)}</p></div>', unsafe_allow_html=True)


def kpi(label: str, value: object, icon: str, hint: str, accent: str = PURPLE) -> None:
    """Display a metric card without fabricated percentage deltas."""
    st.markdown(f'<div class="kpi" style="--kpi-accent:{accent}"><span class="icon">{escape(icon)}</span><div class="label">{escape(label)}</div><div class="value">{escape(value)}</div><div class="hint">{escape(hint)}</div></div>', unsafe_allow_html=True)


def metrics(df: pd.DataFrame) -> None:
    """Draw executive metrics computed from the filtered video grain."""
    cards = [
        ("Videos analyzed", fmt(len(df), False), "▣", "Videos in the current selection", PURPLE),
        ("Total views", fmt(total(df, "view_count")), "◉", "Current cumulative views", CYAN),
        ("Total likes", fmt(total(df, "like_count")), "♡", "Current cumulative likes", PINK),
        ("Comments ingested", fmt(total(df, "ingested_top_level_comments"), False), "☷", "Top-level comments in Silver", "#FFBC73"),
    ]
    for col, card in zip(st.columns(4, gap="medium"), cards):
        with col:
            kpi(*card)


def section(title: str, caption: str = "") -> None:
    """Small section header that does not overtake the chart content."""
    st.markdown(f'<div class="panel-title">{escape(title)}</div><div class="panel-caption">{escape(caption)}</div>', unsafe_allow_html=True)


def bar_chart(df: pd.DataFrame, category: str, value: str, *, height: int = 300, color: str = PURPLE, horizontal: bool = True) -> None:
    """Create accessible Altair rankings with hover tooltips and dark-theme styling."""
    if df.empty or category not in df or value not in df:
        st.markdown('<div class="empty">No records for this selection.</div>', unsafe_allow_html=True)
        return
    frame = df[[category, value]].copy()
    frame[value] = pd.to_numeric(frame[value], errors="coerce")
    frame[category] = frame[category].fillna("Unknown").astype(str)
    frame = frame.dropna(subset=[value])
    if frame.empty:
        st.info("This metric is unavailable for the selected records.")
        return
    tip = [alt.Tooltip(category, type="nominal", title="Item"), alt.Tooltip(value, type="quantitative", title="Value", format=",.0f")]
    if horizontal:
        enc = dict(y=alt.Y(f"{category}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=175)), x=alt.X(f"{value}:Q", title=None, axis=alt.Axis(format="~s")), tooltip=tip)
    else:
        enc = dict(x=alt.X(f"{category}:N", sort=None, title=None, axis=alt.Axis(labelAngle=-25)), y=alt.Y(f"{value}:Q", title=None, axis=alt.Axis(format="~s")), tooltip=tip)
    chart = alt.Chart(frame).mark_bar(color=color, cornerRadiusEnd=6, size=20).encode(**enc).properties(height=height)
    chart = chart.configure_view(stroke=None).configure_axis(gridColor=GRID, gridOpacity=.65, labelColor="#A5A6BE", titleColor="#A5A6BE", domain=False, tickColor=GRID).configure(background=BG)
    st.altair_chart(chart, use_container_width=True)


def data_table(df: pd.DataFrame, *, height: int = 390) -> None:
    """Display a scrollable table with balanced use of screen space."""
    st.dataframe(df, use_container_width=True, hide_index=True, height=height)



# NLP integration is intentionally read-only and schema-aware: the colleague's
# inference job must write predictions before any sentiment KPIs can be shown.
SENTIMENT_SCHEMAS = ("lakehouse.silver", "lakehouse.gold")
SENTIMENT_LABEL_FIELDS = ("sentiment_label", "predicted_sentiment", "predicted_label", "sentiment", "prediction_label", "label", "prediction")
SENTIMENT_CONFIDENCE_FIELDS = ("confidence_score", "confidence", "prediction_confidence", "score", "probability")
SENTIMENT_MODEL_FIELDS = ("model_version", "model_name", "model_id")
SENTIMENT_TIME_FIELDS = ("predicted_at", "prediction_timestamp", "inference_timestamp", "inference_at", "processed_at", "created_at")


def first_column(columns: list[str], candidates: tuple[str, ...]) -> str | None:
    """Find a model-dependent field without guessing what its values mean."""
    return next((c for c in candidates if c in columns), None)


@st.cache_data(ttl=90, show_spinner=False)
def locate_sentiment_table() -> tuple[str | None, dict[str, str], list[str]]:
    """Discover a read-only Iceberg table with comment IDs and predictions.

    Look only in the known lakehouse namespaces, prioritizing descriptive
    prediction tables. The function does not imply that inference has run.
    """
    candidates = []
    inspected = []
    for schema in SENTIMENT_SCHEMAS:
        try:
            names = query(f"SHOW TABLES IN {schema}")
        except Exception as exc:
            inspected.append(f"{schema}: unavailable ({str(exc)[:140]})")
            continue
        if "tableName" not in names.columns:
            inspected.append(f"{schema}: SHOW TABLES returned unexpected columns: {list(names.columns)}")
            continue
        for name in names["tableName"].dropna().astype(str):
            if any(key in name.lower() for key in ("sentiment", "prediction", "inference")):
                candidates.append((schema, name))
    # Prefer explicit prediction tables; allow other identified sentiment stores.
    candidates.sort(key=lambda x: ("prediction" not in x[1].lower(), "sentiment" not in x[1].lower()))
    for schema, table in candidates:
        # Only identifier characters from catalog metadata are allowed here.
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table):
            continue
        full_name = f"{schema}.{table}"
        try:
            columns = [str(c).lower() for c in query(f"SELECT * FROM {full_name} LIMIT 0").columns]
        except Exception as exc:
            inspected.append(f"{full_name}: unreadable ({str(exc)[:140]})")
            continue
        label = first_column(columns, SENTIMENT_LABEL_FIELDS)
        if "comment_id" in columns and label:
            fields = {"comment_id": "comment_id", "label": label}
            for key, choices in (("confidence", SENTIMENT_CONFIDENCE_FIELDS), ("model", SENTIMENT_MODEL_FIELDS), ("timestamp", SENTIMENT_TIME_FIELDS)):
                col = first_column(columns, choices)
                if col:
                    fields[key] = col
            if "video_id" in columns:
                fields["video_id"] = "video_id"
            return full_name, fields, inspected
        inspected.append(f"{full_name}: no comment_id / sentiment label pair; columns={columns}")
    return None, {}, inspected


@st.cache_data(ttl=90, show_spinner=False)
def sentiment_records(table: str, fields: dict[str, str], limit: int = 20000) -> pd.DataFrame:
    """Read an explicitly bounded real prediction sample, no fabricated data."""
    selected = [f"{fields['comment_id']} AS comment_id", f"{fields['label']} AS sentiment_raw"]
    for key, alias in (("confidence", "confidence_raw"), ("model", "model_version"), ("timestamp", "predicted_at"), ("video_id", "source_video_id")):
        if key in fields:
            selected.append(f"{fields[key]} AS {alias}")
    return query(f"SELECT {', '.join(selected)} FROM {table} LIMIT {int(limit)}")


def normalize_sentiment(value: object) -> str:
    """Keep unfamiliar labels visible instead of guessing numeric mappings."""
    if value is None or pd.isna(value):
        return "Unlabeled"
    raw = str(value).strip()
    key = raw.lower()
    known = {"positive": "Positive", "positif": "Positive", "pos": "Positive", "negative": "Negative", "negatif": "Negative", "négatif": "Negative", "neg": "Negative", "neutral": "Neutral", "neutre": "Neutral", "neu": "Neutral"}
    return known.get(key, raw if raw else "Unlabeled")


def display_sentiment_page(videos: pd.DataFrame, selected_channel: str, period: str, date_dimension: str, date_selection: object, today: date) -> None:
    """Join real inferred labels to Silver comments and render NLP analytics."""
    hero("Sentiment intelligence", "Understand audience opinion across ingested YouTube comments, grounded in real model predictions.", "NLP ANALYTICS")
    table, fields, inspected = locate_sentiment_table()
    if not table:
        st.markdown('<div class="empty"><div style="font-size:2rem;margin-bottom:6px">◈</div><b>No Iceberg sentiment prediction table detected</b><br><span style="color:#9999b5">The inference script must run and persist comment-level results before sentiment analytics can be displayed.</span></div>', unsafe_allow_html=True)
        st.markdown('<div class="section-cap">Available ingestion baseline</div>', unsafe_allow_html=True)
        kpi("Top-level comments ingested", fmt(total(videos, "ingested_top_level_comments"), False), "☷", "Available in Silver before sentiment inference", PURPLE)
        with st.expander("Diagnostics / expected input contract"):
            st.code("""lakehouse.silver.<sentiment_prediction_table>
comment_id STRING
sentiment_label STRING  -- or predicted_label / sentiment / prediction
confidence DOUBLE     -- optional
model_version STRING  -- optional
predicted_at TIMESTAMP -- optional""")
            st.write("Discovered tables and checks:", inspected or "No sentiment-like table names found in Silver / Gold.")
            st.caption("A local Python inference file does not mean predictions were written to Iceberg.")
        return
    st.markdown(f'<div class="filter-summary"><strong>Prediction source:</strong> {escape(table)} &nbsp;·&nbsp; <strong>Join key:</strong> comment_id</div>', unsafe_allow_html=True)
    try:
        preds = sentiment_records(table, fields)
        comments = query("SELECT comment_id, video_id, channel_id, text_original, published_at, ingested_at FROM lakehouse.silver.comments LIMIT 20000")
    except Exception as exc:
        st.error(f"Unable to read prediction/comment data: {str(exc)[:600]}")
        return
    if preds.empty:
        st.info("The prediction table exists but contains no predictions yet. Execute the NLP inference pipeline before refreshing.")
        return
    # Retain one prediction per comment and model version, prioritizing the newest timestamp.
    preds["comment_id"] = preds["comment_id"].astype("string")
    preds = preds.dropna(subset=["comment_id"])
    if "model_version" not in preds:
        preds["model_version"] = "Version not recorded"
    preds["model_version"] = preds["model_version"].fillna("Version not recorded").astype(str)
    versions = sorted(preds["model_version"].unique().tolist())
    model_choice = st.selectbox("Model version", versions, help="Selecting one model avoids counting the same comment twice across model versions.")
    preds = preds.loc[preds["model_version"] == model_choice].copy()
    if "predicted_at" in preds:
        preds["predicted_at"] = pd.to_datetime(preds["predicted_at"], errors="coerce", utc=True)
        preds = preds.sort_values("predicted_at", na_position="first")
    preds = preds.drop_duplicates(subset=["comment_id"], keep="last")
    preds["sentiment"] = preds["sentiment_raw"].map(normalize_sentiment)
    if "confidence_raw" in preds:
        # Scalar confidence only; vector probability data is not silently converted.
        preds["confidence_numeric"] = pd.to_numeric(preds["confidence_raw"], errors="coerce")
    comments["comment_id"] = comments["comment_id"].astype("string")
    comments = comments.drop_duplicates(subset=["comment_id"])
    joined = comments.merge(preds, on="comment_id", how="left", validate="one_to_one", indicator=True)
    if not videos.empty:
        allowed = set(videos["video_id"].dropna().astype(str))
        joined = joined.loc[joined["video_id"].astype(str).isin(allowed)].copy()
    else:
        joined = joined.iloc[0:0].copy()
    # The page's dates refer to comments, not to the videos' publication timestamps.
    if period != "All time":
        field = "published_at" if date_dimension == "Publication date" else "ingested_at"
        dt = pd.to_datetime(joined[field], errors="coerce", utc=True)
        if period == "Custom" and isinstance(date_selection, (tuple, list)) and len(date_selection) == 2:
            start, end = date_selection
        elif period != "Custom":
            days = {"Last 7 days": 7, "Last 30 days": 30, "Last 90 days": 90, "Last 12 months": 365}[period]
            start, end = today - timedelta(days=days), today
        else:
            st.info("Select both dates to filter sentiment.")
            return
        start_ts = pd.Timestamp(start, tz="UTC")
        end_exclusive = pd.Timestamp(end + timedelta(days=1), tz="UTC")
        joined = joined.loc[dt.ge(start_ts) & dt.lt(end_exclusive)].copy()
    if joined.empty:
        st.info("No ingested comments match the current channel/date selection. Expand the time range or choose All time.")
        return
    joined["predicted"] = joined["_merge"].eq("both") & joined["sentiment"].notna() & joined["sentiment"].ne("Unlabeled")
    classified = joined.loc[joined["predicted"]].copy()
    count = len(joined)
    classified_count = len(classified)
    coverage = 100.0 * classified_count / count if count else None
    distribution = classified["sentiment"].value_counts().rename_axis("sentiment").reset_index(name="comments")
    positive = int((classified["sentiment"] == "Positive").sum())
    negative = int((classified["sentiment"] == "Negative").sum())
    neutral = int((classified["sentiment"] == "Neutral").sum())
    for col, details in zip(st.columns(4), [
        ("Predicted comments", fmt(classified_count, False), "◈", "Comments with a model label", PURPLE),
        ("Sentiment coverage", f"{coverage:.1f}%" if coverage is not None else "N/A", "◎", f"{classified_count} of {count} ingested comments", CYAN),
        ("Positive", fmt(positive, False), "♡", "Labeled positive", "#50D6AC"),
        ("Negative", fmt(negative, False), "!", "Labeled negative", PINK),
    ]):
        with col:
            kpi(*details)
    st.caption(f"Neutral: {neutral} · Selected model: {model_choice} · Scope: ingested top-level comments. Labels are model predictions, not verified ground truth.")
    if classified.empty:
        st.warning("Prediction records exist, but none match the ingested comments in this selection. Verify comment_id and the inference input source.")
        return
    left, right = st.columns([1.0, 1.0], gap="large")
    with left:
        section("Sentiment distribution", "Actual model labels; unfamiliar numeric labels are shown unchanged")
        bar_chart(distribution, "sentiment", "comments", height=300, horizontal=False, color=PURPLE)
    with right:
        section("Model metadata", "Observability of the current inference output")
        st.markdown(f'<div class="stat-row"><span>Model version</span><strong>{escape(model_choice)}</strong></div>', unsafe_allow_html=True)
        st.markdown(f'<div class="stat-row"><span>Unpredicted comments</span><strong>{count-classified_count}</strong></div>', unsafe_allow_html=True)
        if "confidence_numeric" in classified and classified["confidence_numeric"].notna().any():
            st.markdown(f'<div class="stat-row"><span>Average raw confidence</span><strong>{classified["confidence_numeric"].mean():.3f}</strong></div>', unsafe_allow_html=True)
        else:
            st.caption("Confidence scores are not available as scalar values in this model output.")
    st.markdown('<div class="section-cap">Predictions explorer</div>', unsafe_allow_html=True)
    choices = ["All labels"] + sorted(classified["sentiment"].unique().tolist())
    chosen_label = st.selectbox("Sentiment filter", choices)
    display = classified if chosen_label == "All labels" else classified.loc[classified["sentiment"] == chosen_label]
    columns = [c for c in ("comment_id", "video_id", "text_original", "sentiment", "confidence_numeric", "model_version", "predicted_at") if c in display]
    data_table(display[columns], height=360)
    st.download_button("↓ Export sentiment predictions CSV", display[columns].to_csv(index=False).encode("utf-8"), file_name="youtube_sentiment_predictions.csv", mime="text/csv")
    if len(preds) >= 20000 or len(comments) >= 20000:
        st.warning("Results are capped at 20,000 rows per table. Add server-side pagination for larger datasets.")

# Sidebar: global controls apply to the analytics pages (not to platform health).
with st.sidebar:
    st.markdown('<div class="brand"><div class="brand-logo">▶</div><div><strong>YouTube Intelligence</strong><small>ANALYTICS PLATFORM</small></div></div>', unsafe_allow_html=True)
    st.markdown('<div class="nav-title">WORKSPACE</div>', unsafe_allow_html=True)
    page = st.radio("Workspace", NAV, label_visibility="collapsed", index=0)
    st.divider()
    st.markdown('<div class="nav-title">GLOBAL FILTERS</div>', unsafe_allow_html=True)
    period = st.selectbox(
        "Date range",
        ["All time", "Last 7 days", "Last 30 days", "Last 90 days", "Last 12 months", "Custom"],
        index=0,
        key="period",
    )
    date_dimension = st.selectbox(
        "Time dimension", ["Publication date", "Ingestion date"],
        help="Selects videos by publication or latest recorded ingestion date. It does not reconstruct views accrued in the selected period.",
    )
    today = datetime.now(timezone.utc).date()
    date_selection = None
    if period == "Custom":
        # Two compact fields prevent Streamlit's native combined range widget
        # from overflowing the sidebar at narrow viewport widths.
        start_date = st.date_input(
            "From (UTC)", value=today - timedelta(days=365),
            max_value=today, format="YYYY-MM-DD", key="custom_from",
        )
        end_date = st.date_input(
            "To (UTC)", value=today,
            max_value=today, format="YYYY-MM-DD", key="custom_to",
        )
        date_selection = (start_date, end_date)
    st.markdown('<div class="meta-row">Dates are evaluated in UTC.<br>Views and likes are cumulative observations.</div>', unsafe_allow_html=True)
    st.divider()
    if st.button("↻  Refresh SQL data", use_container_width=True):
        query.clear()
        st.rerun()
    st.markdown('<div class="meta-row"><span class="indicator"></span> Iceberg Gold · SQL connected when queries succeed</div>', unsafe_allow_html=True)

# The first query confirms a readable Gold catalog before the rest of the page.
try:
    channels_df = query(f"SELECT DISTINCT channel_id, channel_title FROM {TABLES['video']} ORDER BY channel_title")
    if channels_df.empty:
        hero("No Gold data", "The catalog is reachable but currently contains no videos.", "DATA STATUS")
        st.stop()
except Exception as exc:
    hero("Connection unavailable", "Spark SQL could not provide the live Iceberg Gold dataset.", "CONNECTION STATUS")
    st.error(f"Spark SQL error: {str(exc)[:800]}")
    st.code(f"SPARK_THRIFT_HOST={os.getenv('SPARK_THRIFT_HOST', 'youtube-spark')}\nSPARK_THRIFT_PORT={os.getenv('SPARK_THRIFT_PORT', '10000')}\nSPARK_THRIFT_USER={os.getenv('SPARK_THRIFT_USER', 'spark')}")
    st.caption("No synthetic values are displayed. Check Spark Thrift Server and its Iceberg classpath.")
    st.stop()

with st.sidebar:
    channel_options = ["All channels"] + sorted(channels_df["channel_title"].dropna().astype(str).unique().tolist())
    selected_channel = st.selectbox("Channel", channel_options)

filters: list[str] = []
if selected_channel != "All channels":
    # Values originate from the read-only channel list, but must still be escaped.
    filters.append("channel_title = '" + selected_channel.replace("'", "''") + "'")
time_field = "published_at" if date_dimension == "Publication date" else "source_video_ingested_at"
if period in {"Last 7 days", "Last 30 days", "Last 90 days", "Last 12 months"}:
    days = {"Last 7 days": 7, "Last 30 days": 30, "Last 90 days": 90, "Last 12 months": 365}[period]
    start = today - timedelta(days=days)
    end_exclusive = today + timedelta(days=1)
    filters += [f"{time_field} >= TIMESTAMP '{start} 00:00:00'", f"{time_field} < TIMESTAMP '{end_exclusive} 00:00:00'"]
elif period == "Custom":
    if not isinstance(date_selection, (tuple, list)) or len(date_selection) != 2:
        st.info("Select both the start and end dates to apply the filter.")
        st.stop()
    start, end = date_selection
    if start > end:
        st.error("Start date must precede end date.")
        st.stop()
    filters += [f"{time_field} >= TIMESTAMP '{start} 00:00:00'", f"{time_field} < TIMESTAMP '{end + timedelta(days=1)} 00:00:00'"]
where = ("WHERE " + " AND ".join(filters)) if filters else ""

# Health queries are independent of the content filter but video data for the
# current selection is loaded for every page to keep widgets consistent.
try:
    videos = query(f"SELECT * FROM {TABLES['video']} {where}")
except Exception as exc:
    st.error(f"The filtered Gold query failed: {str(exc)[:800]}")
    st.stop()

def empty_selection_message() -> None:
    """Explain why filtering can legitimately produce an empty analytical cohort."""
    st.markdown(
        '<div class="no-results"><h3>No videos match your current filters</h3>'
        '<p>The selected channel or date range has no matching video publication/ingestion records. '
        'Use <strong>All time</strong> or extend the dates. Existing Gold data has not been deleted.</p></div>', unsafe_allow_html=True,
    )


# Show the active filter near the workspace rather than burying context in sidebar.
filter_description = (
    f"<strong>Channel:</strong> {escape(selected_channel)}"
    f" &nbsp;·&nbsp; <strong>Period:</strong> {escape(period)}"
    f" &nbsp;·&nbsp; <strong>Dimension:</strong> {escape(date_dimension)}"
)
st.markdown(f'<div class="filter-summary">{filter_description}</div>', unsafe_allow_html=True)

if page == "Overview":
    hero("Performance overview", "Your content intelligence command center — audience reach, channel performance and ingestion coverage.", "EXECUTIVE OVERVIEW")
    metrics(videos)
    st.markdown('<div class="note">Snapshot metrics represent the latest available cumulative YouTube counters, not activity accrued during the selected dates.</div>', unsafe_allow_html=True)
    if videos.empty:
        empty_selection_message()
    left, right = st.columns([1.05, 1], gap="large")
    with left:
        section("Reach by channel", "Cumulative views across analyzed videos")
        if not videos.empty:
            channel_summary = videos.groupby("channel_title", dropna=False).agg(total_views=("view_count", "sum")).reset_index()
            bar_chart(channel_summary, "channel_title", "total_views", height=320, color=PURPLE)
        else:
            st.info("No videos in the selected range.")
    with right:
        section("Top performing videos", "Ranked by cumulative views")
        if not videos.empty:
            top = videos.sort_values("view_count", ascending=False).head(7).copy()
            top["video"] = top["title"].fillna("Untitled").str.slice(0, 29)
            bar_chart(top, "video", "view_count", height=320, color=CYAN)
        else:
            st.info("No videos in the selected range.")
    st.markdown('<div class="section-cap">Data confidence</div>', unsafe_allow_html=True)
    cols = st.columns(3)
    quality = [
        ("Comment-count coverage", f"{videos['youtube_comment_count'].notna().sum()} / {len(videos)}", "Videos reporting YouTube comment counts"),
        ("View-count coverage", f"{videos['view_count'].notna().sum()} / {len(videos)}", "Videos with a recorded view count"),
        ("Engagement coverage", f"{videos['engagement_rate_pct'].notna().sum()} / {len(videos)}", "Videos with calculable engagement"),
    ]
    for col, card in zip(cols, quality):
        with col:
            kpi(card[0], card[1], "✓", card[2], CYAN)

elif page == "Video Analytics":
    hero("Video intelligence", "Discover the most influential content and investigate performance across every video.", "CONTENT PERFORMANCE")
    metrics(videos)
    if videos.empty:
        empty_selection_message()
    st.markdown('<div class="section-cap">Explore videos</div>', unsafe_allow_html=True)
    controls = st.columns([1.3, .7])
    with controls[0]:
        search = st.text_input("Search videos", placeholder="Search title or video ID…")
    with controls[1]:
        ranking = st.selectbox("Rank by", ["view_count", "like_count", "engagement_rate_pct", "average_views_per_day_since_publication"], format_func=lambda s: {"view_count":"Views", "like_count":"Likes", "engagement_rate_pct":"Engagement (%)", "average_views_per_day_since_publication":"Average views/day"}[s])
    selected = videos.copy()
    if search:
        mask = selected["title"].fillna("").str.contains(search, case=False, regex=False) | selected["video_id"].fillna("").str.contains(search, case=False, regex=False)
        selected = selected.loc[mask]
    overview_col, detail_col = st.columns([.95, 1.2], gap="large")
    with overview_col:
        section("Performance ranking", f"Top {min(len(selected),10)} results")
        top = selected.sort_values(ranking, ascending=False).head(10).copy()
        top["video"] = top["title"].fillna("Untitled").str.slice(0, 29)
        bar_chart(top, "video", ranking, height=375, color=PURPLE)
    with detail_col:
        section("Video details", "Select a video to inspect its available metrics")
        if selected.empty:
            st.info("No matching video. Clear the search or expand your date range.")
        else:
            options = selected.sort_values(ranking, ascending=False)
            by_id = {str(row.video_id): row for row in options.itertuples(index=False)}
            video_id = st.selectbox("Video", list(by_id), format_func=lambda v: str(by_id[v].title)[:65], label_visibility="collapsed")
            item = by_id[video_id]
            st.markdown(f'<div class="stat-row"><span>Channel</span><strong>{escape(item.channel_title)}</strong></div><div class="stat-row"><span>Views</span><strong>{escape(fmt(item.view_count, False))}</strong></div><div class="stat-row"><span>Likes</span><strong>{escape(fmt(item.like_count, False))}</strong></div><div class="stat-row"><span>Engagement rate</span><strong>{escape("N/A" if pd.isna(item.engagement_rate_pct) else f"{item.engagement_rate_pct:.2f}%")}</strong></div>', unsafe_allow_html=True)
            st.link_button("▶  Open on YouTube", f"https://www.youtube.com/watch?v={video_id}", use_container_width=True)
    st.markdown('<div class="section-cap">Video catalog</div>', unsafe_allow_html=True)
    show = ["title", "channel_title", "published_at", "view_count", "like_count", "youtube_comment_count", "ingested_top_level_comments", "engagement_rate_pct", "video_id"]
    data_table(selected.sort_values(ranking, ascending=False)[show], height=390)

elif page == "Channel Analytics":
    hero("Channel intelligence", "Compare content performance and data coverage between the channels in your sample.", "CHANNEL PERFORMANCE")
    metrics(videos)
    if videos.empty:
        empty_selection_message()
    st.markdown('<div class="note">Channel totals below are recomputed from the current filtered video selection. The stored Gold channel aggregates cover the entire sample.</div>', unsafe_allow_html=True)
    if not videos.empty:
        grouped = videos.groupby("channel_title", dropna=False).agg(videos=("video_id", "count"), views=("view_count", "sum"), likes=("like_count", "sum"), comments_ingested=("ingested_top_level_comments", "sum"), with_engagement=("engagement_rate_pct", "count")).reset_index()
        a, b = st.columns(2, gap="large")
        with a:
            section("Channel reach", "Current cumulative views")
            bar_chart(grouped, "channel_title", "views", height=330)
        with b:
            section("Publishing footprint", "Videos in the current selection")
            bar_chart(grouped, "channel_title", "videos", height=330, color=CYAN)
        st.markdown('<div class="section-cap">Channel comparison</div>', unsafe_allow_html=True)
        data_table(grouped, height=245)
    else:
        st.info("No channel rows match these filters. Set Date range to All time or change the selected channel.")
    if selected_channel == "All channels" and period == "All time":
        with st.expander("Full-sample published Gold channel metrics"):
            data_table(query(f"SELECT * FROM {TABLES['channel']}"), height=260)

elif page == "Monthly Cohorts":
    hero("Publication cohorts", "Understand how the content published in each month performs at the latest available snapshot.", "TEMPORAL ANALYSIS")
    st.markdown('<div class="note">Publication cohorts are NOT a historical time series of views gained each month. Their totals are current cumulative counts.</div>', unsafe_allow_html=True)
    if not videos.empty:
        cohort = videos.copy()
        cohort["publication_month"] = pd.to_datetime(cohort["published_at"], errors="coerce").dt.strftime("%Y-%m")
        cohort = cohort.dropna(subset=["publication_month"])
        grouped = cohort.groupby("publication_month", as_index=False).agg(videos=("video_id", "count"), views=("view_count", "sum"), likes=("like_count", "sum"))
        metrics(videos)
        c1, c2 = st.columns(2, gap="large")
        with c1:
            section("Views by publication month", "Latest cumulative views per publication cohort")
            bar_chart(grouped, "publication_month", "views", height=330, horizontal=False)
        with c2:
            section("Videos published", "Videos per publication cohort")
            bar_chart(grouped, "publication_month", "videos", height=330, color=CYAN, horizontal=False)
        st.markdown('<div class="section-cap">Cohort breakdown</div>', unsafe_allow_html=True)
        data_table(grouped, height=290)
    else:
        empty_selection_message()

elif page == "Platform Health":
    hero("Platform health", "Operational visibility into data completeness, lineage and freshness — grounded in the actual lakehouse.", "DATA RELIABILITY")
    st.markdown('<span class="small-chip">Gold data checks · Read-only</span>', unsafe_allow_html=True)
    raw = query(f"SELECT COUNT(*) AS video_rows, COUNT(DISTINCT video_id) AS unique_videos, SUM(CASE WHEN view_count IS NULL THEN 1 ELSE 0 END) AS missing_views, SUM(CASE WHEN youtube_comment_count IS NULL THEN 1 ELSE 0 END) AS missing_comment_counts, SUM(CASE WHEN view_count = 0 THEN 1 ELSE 0 END) AS zero_view_videos, MAX(computed_at) AS last_gold_build FROM {TABLES['video']}")
    h = raw.iloc[0]
    health_cards = [
        ("Gold records", fmt(h.video_rows, False), "▣", "Total records", PURPLE),
        ("Duplicate IDs", fmt(int(h.video_rows)-int(h.unique_videos), False), "✓", "Video primary-key duplicates", CYAN),
        ("Missing comment stats", fmt(h.missing_comment_counts, False), "!", "YouTube counters unavailable", "#FFBC73"),
        ("Zero-view videos", fmt(h.zero_view_videos, False), "◉", "Recorded as zero, requires review", PINK),
    ]
    for col, card in zip(st.columns(4), health_cards):
        with col:
            kpi(*card)
    st.markdown('<div class="section-cap">Freshness & completeness</div>', unsafe_allow_html=True)
    left, right = st.columns(2, gap="large")
    with left:
        section("Data freshness", "Build timestamp, not a live infrastructure heartbeat")
        computed = h.last_gold_build
        st.markdown(f'<div class="stat-row"><span>Latest Gold computation</span><strong>{escape(computed)}</strong></div><div class="stat-row"><span>Missing view counters</span><strong>{escape(fmt(h.missing_views, False))}</strong></div>', unsafe_allow_html=True)
    with right:
        section("Gold table inventory", "Direct counts from Iceberg")
        for name, table in TABLES.items():
            try:
                count = query(f"SELECT COUNT(*) AS n FROM {table}").iloc[0]["n"]
                st.markdown(f'<div class="stat-row"><span>{escape(name)} metrics</span><strong>{escape(fmt(count, False))} rows</strong></div>', unsafe_allow_html=True)
            except Exception as exc:
                st.warning(f"{name}: {exc}")
    st.markdown('<div class="section-cap">Service observability</div>', unsafe_allow_html=True)
    st.warning("Not monitored yet: Kafka consumer lag, PostgreSQL job failures, HDFS capacity, and Spark executor health. Historical Iceberg records cannot prove these services are currently healthy.")

elif page == "Sentiment Intelligence":
    display_sentiment_page(videos, selected_channel, period, date_dimension, date_selection, today)

elif page == "Data Explorer":
    hero("Data explorer", "Browse, validate and export analytical records from the lakehouse without modifying the data.", "GOLD CATALOG")
    selected = st.selectbox("Gold table", ["Filtered video_metrics", "All channel_metrics", "All channel_monthly_metrics"])
    if selected == "Filtered video_metrics":
        table_data = videos
    elif selected == "All channel_metrics":
        table_data = query(f"SELECT * FROM {TABLES['channel']}")
    else:
        table_data = query(f"SELECT * FROM {TABLES['monthly']}")
    st.markdown(f'<div class="note">{len(table_data)} records · {len(table_data.columns)} columns</div>', unsafe_allow_html=True)
    data_table(table_data, height=540)
    st.download_button("↓  Export as CSV", table_data.to_csv(index=False).encode("utf-8"), file_name="youtube_gold_export.csv", mime="text/csv")

st.markdown('<div class="section-line"></div><div class="meta-row">YOUTUBE INTELLIGENCE  ·  APACHE ICEBERG / HDFS  ·  SPARK SQL  ·  REAL DATA ONLY</div>', unsafe_allow_html=True)

