import json
import logging
import threading
import time
from datetime import datetime, timezone
from collections import deque

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# ──────────────────────────── project imports ─────────────────────────────
from config import (
    PRODUCT_POPULARITY_KEY,
    EVENT_COUNTER_KEY,
    USER_ACTIVITY_KEY_PREFIX,
    CACHE_TOP_PRODUCTS_KEY,
    CACHE_RECENT_USERS_KEY,
    PUBSUB_CHANNEL,
    STREAM_KEY,
    HOT_THRESHOLD,
    PRODUCTS,
    USERS,
    get_redis_client,
)

# ──────────────────────────── logging ─────────────────────────────────────
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s | dashboard | %(levelname)s | %(message)s")
logger = logging.getLogger("dashboard")

# ═══════════════════════════════════════════════════════════════════════════
# 1.  PAGE CONFIG & GLOBAL CSS
# ═══════════════════════════════════════════════════════════════════════════

st.set_page_config(
    page_title="E-Commerce Real-Time Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# --------------- inject Google Font + custom theme CSS --------------------
_CSS = """
<style>
/* ── Google Font ────────────────────────────────────────────────────── */
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');

html, body, [class*="css"], .stMarkdown, .stMetric, .stTabs [data-baseweb="tab"] {
    font-family: 'Inter', sans-serif !important;
}

/* ── KPI metric cards ───────────────────────────────────────────────── */
.kpi-card {
    background: linear-gradient(135deg,#667eea 0%,#764ba2 100%);
    padding: 22px 18px;
    border-radius: 16px;
    text-align: center;
    color: #fff;
    box-shadow: 0 8px 32px rgba(102,126,234,.35);
    transition: transform .15s ease, box-shadow .15s ease;
}
.kpi-card:hover {
    transform: translateY(-4px);
    box-shadow: 0 12px 40px rgba(102,126,234,.45);
}
.kpi-val   { font-size: 2.4rem; font-weight: 800; margin: 0; line-height: 1.1; }
.kpi-label { font-size: .85rem; opacity: .82; margin-top: 6px; font-weight: 500; }
.kpi-delta { font-size: .78rem; opacity: .72; margin-top: 2px; }

/* ── variant gradients for different cards ───── */
.kpi-views     { background: linear-gradient(135deg,#43e97b 0%,#38f9d7 100%); color:#1a1a2e; }
.kpi-cart      { background: linear-gradient(135deg,#fa709a 0%,#fee140 100%); color:#1a1a2e; }
.kpi-purchase  { background: linear-gradient(135deg,#a18cd1 0%,#fbc2eb 100%); color:#1a1a2e; }
.kpi-stream    { background: linear-gradient(135deg,#fbc2eb 0%,#a6c1ee 100%); color:#1a1a2e; }

/* ── alert cards ────────────────────────────────────────────────────── */
.alert-card {
    background: linear-gradient(135deg,#f093fb 0%,#f5576c 100%);
    padding: 14px 20px;
    border-radius: 12px;
    color: #fff;
    margin-bottom: 10px;
    font-weight: 600;
    box-shadow: 0 4px 20px rgba(245,87,108,.30);
    animation: slideIn .35s ease;
}
@keyframes slideIn {
    from { opacity:0; transform:translateX(-12px); }
    to   { opacity:1; transform:translateX(0); }
}

/* ── status dot ─────────────────────────────────────────────────────── */
.dot-online  { color:#00e676; font-weight:700; }
.dot-offline { color:#ff1744; font-weight:700; }

/* ── leaderboard rank badge ─────────────────────────────────────────── */
.rank-badge {
    display: inline-block;
    width: 28px; height: 28px;
    line-height: 28px;
    border-radius: 50%;
    text-align: center;
    font-weight: 700;
    font-size: .82rem;
    color: #fff;
}
.rank-1 { background: linear-gradient(135deg,#f7971e,#ffd200); }
.rank-2 { background: linear-gradient(135deg,#bdc3c7,#95a5a6); }
.rank-3 { background: linear-gradient(135deg,#e67e22,#d35400); }
.rank-n { background: #555; }

/* ── Plotly chart container polish ──────────────────────────────────── */
.js-plotly-plot .plotly .main-svg { border-radius: 12px; }

/* ── hide Streamlit branding ────────────────────────────────────────── */
#MainMenu {visibility:hidden;}
footer    {visibility:hidden;}

/* ── tab styling ────────────────────────────────────────────────────── */
.stTabs [data-baseweb="tab-list"] {
    gap: 8px;
}
.stTabs [data-baseweb="tab"] {
    padding: 10px 24px;
    border-radius: 10px 10px 0 0;
    font-weight: 600;
}
</style>
"""
st.markdown(_CSS, unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════════════
# 2.  REDIS CONNECTION (cached resource — survives reruns)
# ═══════════════════════════════════════════════════════════════════════════

@st.cache_resource
def _get_redis():
    """Shared Redis client cached across Streamlit reruns."""
    return get_redis_client()


def _redis_ok(r) -> bool:
    """Ping Redis and return True if reachable."""
    try:
        r.ping()
        return True
    except Exception:
        return False


# ═══════════════════════════════════════════════════════════════════════════
# 3.  PUB/SUB ALERT COLLECTOR  (background thread)
# ═══════════════════════════════════════════════════════════════════════════

# We keep alerts in session_state so they persist across reruns.
if "hot_alerts" not in st.session_state:
    st.session_state.hot_alerts = deque(maxlen=50)
if "pubsub_started" not in st.session_state:
    st.session_state.pubsub_started = False


def _alert_listener():
    """Background daemon that subscribes to the hot-products channel."""
    try:
        conn = get_redis_client()       # dedicated connection for blocking listen
        ps = conn.pubsub()
        ps.subscribe(PUBSUB_CHANNEL)
        for msg in ps.listen():
            if msg["type"] == "message":
                try:
                    data = json.loads(msg["data"])
                except (json.JSONDecodeError, TypeError):
                    data = {"alert": str(msg["data"])}
                st.session_state.hot_alerts.appendleft({
                    "time": datetime.now(timezone.utc).strftime("%H:%M:%S"),
                    "product": data.get("product_id", "?"),
                    "score": data.get("score", "?"),
                    "message": data.get("alert", str(data)),
                })
    except Exception as exc:
        logger.error("Pub/Sub listener error: %s", exc)


def _start_pubsub():
    """Launch the listener thread exactly once per session."""
    if not st.session_state.pubsub_started:
        t = threading.Thread(target=_alert_listener, daemon=True)
        t.start()
        st.session_state.pubsub_started = True
        logger.info("Pub/Sub listener thread started.")


# ═══════════════════════════════════════════════════════════════════════════
# 4.  DATA-FETCHING FUNCTIONS  (with @st.cache_data short TTL)
# ═══════════════════════════════════════════════════════════════════════════

@st.cache_data(ttl=10)
def load_event_counts() -> dict:
    """Return {event_type: count} from the global counters hash."""
    r = _get_redis()
    raw = r.hgetall(EVENT_COUNTER_KEY)
    return {k: int(v) for k, v in raw.items()} if raw else {}


@st.cache_data(ttl=10)
def load_top_products(n: int = 20):
    """
    Return a DataFrame with columns [Product, Score] from the cached top
    products string.  Falls back to ZREVRANGE if cache is expired.
    """
    r = _get_redis()
    # Try cache first (fast path)
    cached = r.get(CACHE_TOP_PRODUCTS_KEY)
    if cached:
        data = json.loads(cached)          # list of [product, score]
    else:
        data = r.zrevrange(PRODUCT_POPULARITY_KEY, 0, n - 1, withscores=True)
    if not data:
        return pd.DataFrame(columns=["Product", "Score"])
    df = pd.DataFrame(data, columns=["Product", "Score"])
    df["Score"] = df["Score"].astype(float)
    return df


@st.cache_data(ttl=10)
def load_all_product_scores():
    """Return ALL products and their scores as a DataFrame (for heatmap / full table)."""
    r = _get_redis()
    data = r.zrevrange(PRODUCT_POPULARITY_KEY, 0, -1, withscores=True)
    if not data:
        return pd.DataFrame(columns=["Product", "Score"])
    df = pd.DataFrame(data, columns=["Product", "Score"])
    df["Score"] = df["Score"].astype(float)
    return df


@st.cache_data(ttl=10)
def load_recent_users():
    """Return a list of dicts [{ user_id, last_seen, last_event_type, last_product }]."""
    r = _get_redis()
    # Try cache
    cached = r.get(CACHE_RECENT_USERS_KEY)
    if cached:
        return json.loads(cached)
    # Fallback: scan user hashes
    users = []
    cursor = "0"
    while True:
        cursor, keys = r.scan(cursor=cursor,
                              match=f"{USER_ACTIVITY_KEY_PREFIX}*",
                              count=200)
        for key in keys:
            info = r.hgetall(key)
            users.append({
                "user_id": key.replace(USER_ACTIVITY_KEY_PREFIX, ""),
                "last_seen": info.get("last_seen", ""),
                "last_event_type": info.get("last_event_type", ""),
                "last_product": info.get("last_product", ""),
            })
        if cursor == "0" or cursor == 0:
            break
    users.sort(key=lambda u: u.get("last_seen", ""), reverse=True)
    return users


@st.cache_data(ttl=10)
def load_user_events(user_id: str) -> list:
    """Return the list of stored events for a specific user."""
    r = _get_redis()
    raw = r.hget(f"{USER_ACTIVITY_KEY_PREFIX}{user_id}", "events")
    if raw:
        return json.loads(raw)
    return []


@st.cache_data(ttl=10)
def load_stream_info():
    """Return stream length and the last N entries for sparkline data."""
    r = _get_redis()
    length = 0
    recent_entries = []
    try:
        length = r.xlen(STREAM_KEY)
        # Read the last 60 entries for the activity sparkline
        raw = r.xrevrange(STREAM_KEY, count=60)
        for entry_id, fields in raw:
            recent_entries.append(fields)
    except Exception:
        pass
    return length, recent_entries


# ═══════════════════════════════════════════════════════════════════════════
# 5.  HELPER RENDERERS
# ═══════════════════════════════════════════════════════════════════════════

def _kpi_html(value, label: str, extra_class: str = "", delta: str = "") -> str:
    """Return HTML for a single KPI card."""
    delta_html = f'<p class="kpi-delta">{delta}</p>' if delta else ""
    return (
        f'<div class="kpi-card {extra_class}">'
        f'  <p class="kpi-val">{value:,}</p>'
        f'  <p class="kpi-label">{label}</p>'
        f'  {delta_html}'
        f'</div>'
    )


def _rank_badge(rank: int) -> str:
    """Return an HTML rank badge."""
    cls = {1: "rank-1", 2: "rank-2", 3: "rank-3"}.get(rank, "rank-n")
    return f'<span class="rank-badge {cls}">{rank}</span>'


# ═══════════════════════════════════════════════════════════════════════════
# 6.  SIDEBAR
# ═══════════════════════════════════════════════════════════════════════════

def render_sidebar():
    """Render sidebar controls: status, filters, settings."""
    with st.sidebar:
        st.markdown("## ⚙️ Dashboard Controls")
        st.divider()

        # ── Redis status ──
        r = _get_redis()
        online = _redis_ok(r)
        if online:
            st.markdown('<p class="dot-online">● Redis Connected</p>',
                        unsafe_allow_html=True)
        else:
            st.markdown('<p class="dot-offline">● Redis Offline</p>',
                        unsafe_allow_html=True)
        st.divider()

        # ── Product filter ──
        st.markdown("### 🔍 Product Filter")
        product_search = st.text_input(
            "Search products", placeholder="e.g. product_5",
            key="product_search",
            help="Filter the Products tab table by product name.",
        )

        # ── User filter ──
        st.markdown("### 👤 User Filter")
        user_search = st.text_input(
            "Search users", placeholder="e.g. user_3",
            key="user_search",
            help="Filter the Users tab by user ID.",
        )

        st.divider()

        # ── Top-N selector ──
        top_n = st.slider("Top N products to show", 5, 20, 10, key="top_n")

        st.divider()

        st.caption(
            f"Auto-refresh every **10 s** · Last: "
            f"{datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}"
        )

    return online, product_search.strip(), user_search.strip(), top_n


# ═══════════════════════════════════════════════════════════════════════════
# 7.  TAB: OVERVIEW
# ═══════════════════════════════════════════════════════════════════════════

def tab_overview():
    """KPI cards, event-distribution pie, activity sparkline."""

    counts = load_event_counts()
    views = counts.get("view", 0)
    carts = counts.get("add_to_cart", 0)
    purchases = counts.get("purchase", 0)
    total = views + carts + purchases
    stream_len, recent_entries = load_stream_info()

    # ── KPI row ──────────────────────────────────────────────────────────
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.markdown(_kpi_html(total, "Total Events"), unsafe_allow_html=True)
    c2.markdown(_kpi_html(views, "Views", "kpi-views"), unsafe_allow_html=True)
    c3.markdown(_kpi_html(carts, "Add to Cart", "kpi-cart"), unsafe_allow_html=True)
    c4.markdown(_kpi_html(purchases, "Purchases", "kpi-purchase"), unsafe_allow_html=True)
    c5.markdown(_kpi_html(stream_len, "Stream Size", "kpi-stream"), unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    # ── Two-column charts ────────────────────────────────────────────────
    col_pie, col_spark = st.columns(2)

    # — Pie: event distribution —
    with col_pie:
        st.markdown("#### 📊 Event Distribution")
        if total > 0:
            pie_df = pd.DataFrame({
                "Event": ["View", "Add to Cart", "Purchase"],
                "Count": [views, carts, purchases],
            })
            fig_pie = px.pie(
                pie_df, names="Event", values="Count",
                color="Event",
                color_discrete_map={
                    "View": "#43e97b",
                    "Add to Cart": "#fa709a",
                    "Purchase": "#a18cd1",
                },
                hole=0.45,
            )
            fig_pie.update_traces(
                textinfo="percent+label",
                hovertemplate="%{label}: %{value:,} (%{percent})<extra></extra>",
            )
            fig_pie.update_layout(
                margin=dict(t=20, b=20, l=20, r=20),
                legend=dict(orientation="h", y=-0.1),
                height=340,
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter"),
            )
            st.plotly_chart(fig_pie, use_container_width=True)
        else:
            st.info("Waiting for events …")

    # — Sparkline: recent event types from last 60 stream entries —
    with col_spark:
        st.markdown("#### ⚡ Recent Activity (last 60 events)")
        if recent_entries:
            spark_df = pd.DataFrame(recent_entries)
            if "event_type" in spark_df.columns:
                spark_df["index"] = range(len(spark_df))
                event_counts_over_time = (
                    spark_df.groupby("event_type")
                    .size()
                    .reset_index(name="Count")
                    .rename(columns={"event_type": "Event Type"})
                )
                fig_bar_spark = px.bar(
                    event_counts_over_time,
                    x="Event Type", y="Count",
                    color="Event Type",
                    color_discrete_map={
                        "view": "#43e97b",
                        "add_to_cart": "#fa709a",
                        "purchase": "#a18cd1",
                    },
                    text_auto=True,
                )
                fig_bar_spark.update_layout(
                    margin=dict(t=20, b=20, l=20, r=20),
                    height=340,
                    showlegend=False,
                    paper_bgcolor="rgba(0,0,0,0)",
                    plot_bgcolor="rgba(0,0,0,0)",
                    xaxis_title="",
                    yaxis_title="Count",
                    font=dict(family="Inter"),
                )
                fig_bar_spark.update_traces(
                    marker_line_width=0,
                    hovertemplate="%{x}: %{y}<extra></extra>",
                )
                st.plotly_chart(fig_bar_spark, use_container_width=True)
            else:
                st.info("Stream data not yet available.")
        else:
            st.info("No recent stream entries.")


# ═══════════════════════════════════════════════════════════════════════════
# 8.  TAB: PRODUCTS
# ═══════════════════════════════════════════════════════════════════════════

def tab_products(product_filter: str, top_n: int):
    """Top-N bar chart + full leaderboard table."""

    df = load_top_products(top_n)
    if df.empty:
        st.info("No product data yet — start the event generator & processor.")
        return

    # Apply optional search filter for the table only
    df_full = load_all_product_scores()

    # ── Interactive Plotly bar chart for Top N ────────────────────────────
    st.markdown(f"#### 🏆 Top {top_n} Products by Popularity Score")
    df_top = df.head(top_n).copy()
    df_top = df_top.sort_values("Score", ascending=True)  # horizontal bar

    fig = px.bar(
        df_top, x="Score", y="Product",
        orientation="h",
        color="Score",
        color_continuous_scale=["#667eea", "#764ba2", "#f093fb", "#f5576c"],
        text_auto=True,
    )
    fig.update_layout(
        margin=dict(t=10, b=10, l=10, r=10),
        height=max(320, top_n * 38),
        coloraxis_showscale=False,
        yaxis_title="",
        xaxis_title="Popularity Score",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Inter"),
    )
    fig.update_traces(
        hovertemplate="<b>%{y}</b><br>Score: %{x:,.0f}<extra></extra>",
        marker_line_width=0,
    )
    st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # ── Full leaderboard table ───────────────────────────────────────────
    st.markdown("#### 📋 Full Product Leaderboard")

    if product_filter:
        df_display = df_full[
            df_full["Product"].str.contains(product_filter, case=False, na=False)
        ].copy()
    else:
        df_display = df_full.copy()

    if df_display.empty:
        st.warning(f'No products matching "{product_filter}".')
        return

    df_display.insert(0, "Rank", range(1, len(df_display) + 1))
    # Tag hot products
    df_display["Status"] = df_display["Score"].apply(
        lambda s: "🔥 HOT" if s >= HOT_THRESHOLD else ""
    )

    st.dataframe(
        df_display,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Rank": st.column_config.NumberColumn("Rank", width="small"),
            "Product": st.column_config.TextColumn("Product"),
            "Score": st.column_config.ProgressColumn(
                "Score",
                min_value=0,
                max_value=float(df_display["Score"].max()) * 1.1 if not df_display.empty else 100,
                format="%.0f",
            ),
            "Status": st.column_config.TextColumn("Status", width="small"),
        },
    )

    # Download button
    csv = df_display.to_csv(index=False)
    st.download_button(
        "📥 Download Leaderboard CSV",
        csv,
        file_name="product_leaderboard.csv",
        mime="text/csv",
    )


# ═══════════════════════════════════════════════════════════════════════════
# 9.  TAB: USERS
# ═══════════════════════════════════════════════════════════════════════════

def tab_users(user_filter: str):
    """User activity table with search, expansion, and CSV export."""

    users = load_recent_users()
    if not users:
        st.info("No user activity yet.")
        return

    df = pd.DataFrame(users)
    # Enrich with extra fields if available
    for col in ["last_event_type", "last_product"]:
        if col not in df.columns:
            df[col] = ""

    # Apply filter
    if user_filter:
        df = df[df["user_id"].str.contains(user_filter, case=False, na=False)]
        if df.empty:
            st.warning(f'No users matching "{user_filter}".')
            return

    st.markdown(f"#### 👤 Active Users ({len(df)})")

    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "user_id": st.column_config.TextColumn("User ID"),
            "last_seen": st.column_config.TextColumn("Last Seen (UTC)"),
            "last_event_type": st.column_config.TextColumn("Last Event"),
            "last_product": st.column_config.TextColumn("Last Product"),
        },
    )

    csv = df.to_csv(index=False)
    st.download_button(
        "📥 Download Users CSV",
        csv,
        file_name="active_users.csv",
        mime="text/csv",
    )

    st.divider()

    # ── Per-user event drill-down ────────────────────────────────────────
    st.markdown("#### 🔎 User Event Drill-Down")
    user_ids = df["user_id"].tolist()
    selected_user = st.selectbox("Select a user", user_ids, key="drill_user")

    if selected_user:
        events = load_user_events(selected_user)
        if events:
            ev_df = pd.DataFrame(events)
            st.dataframe(ev_df, use_container_width=True, hide_index=True)
        else:
            st.info(f"No stored events for {selected_user}.")


# ═══════════════════════════════════════════════════════════════════════════
# 10. TAB: ALERTS
# ═══════════════════════════════════════════════════════════════════════════

def tab_alerts():
    """Hot-product alert feed from the Pub/Sub listener."""

    st.markdown("#### 🔥 Hot Product Alerts")
    st.caption(
        f"A product becomes **hot** when its popularity score reaches "
        f"**{HOT_THRESHOLD}** or higher. Alerts are broadcast via Redis Pub/Sub."
    )

    alerts = list(st.session_state.hot_alerts)

    if not alerts:
        st.info(
            "No hot-product alerts yet. Keep the event generator and processor "
            "running — you'll see alerts here once any product score ≥ "
            f"{HOT_THRESHOLD}."
        )
        return

    # Summary metrics
    unique_products = {a["product"] for a in alerts}
    st.metric("Total Alerts", len(alerts), delta=f"{len(unique_products)} unique products")

    st.divider()

    # Render each alert as a styled card
    for alert in alerts[:25]:
        st.markdown(
            f'<div class="alert-card">'
            f'🕐 {alert["time"]}  &nbsp;—&nbsp; {alert["message"]}'
            f'</div>',
            unsafe_allow_html=True,
        )

    # Export
    alert_df = pd.DataFrame(alerts)
    csv = alert_df.to_csv(index=False)
    st.download_button(
        "📥 Download Alert Log CSV",
        csv,
        file_name="hot_alerts.csv",
        mime="text/csv",
        key="dl_alerts",
    )


# ═══════════════════════════════════════════════════════════════════════════
# 11. TAB: HEATMAP  (Product × Event-Type interaction matrix)
# ═══════════════════════════════════════════════════════════════════════════

def tab_heatmap():
    """
    Build a heatmap of product × event_type interaction frequencies
    from the last 60 stream entries.
    """
    st.markdown("#### 🗺️ Product × Event Type Heatmap")

    _, recent = load_stream_info()
    if not recent:
        st.info("Not enough stream data for a heatmap yet.")
        return

    hm_df = pd.DataFrame(recent)
    if "product_id" not in hm_df.columns or "event_type" not in hm_df.columns:
        st.info("Stream entries missing expected fields.")
        return

    pivot = hm_df.pivot_table(
        index="product_id", columns="event_type", aggfunc="size", fill_value=0
    )

    fig_hm = px.imshow(
        pivot,
        labels=dict(x="Event Type", y="Product", color="Count"),
        color_continuous_scale=["#1a1a2e", "#667eea", "#f5576c", "#ffd200"],
        aspect="auto",
    )
    fig_hm.update_layout(
        margin=dict(t=20, b=20, l=20, r=20),
        height=max(350, len(pivot) * 30),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Inter"),
    )
    st.plotly_chart(fig_hm, use_container_width=True)


# ═══════════════════════════════════════════════════════════════════════════
# 12. MAIN  (compose everything)
# ═══════════════════════════════════════════════════════════════════════════

def main():
    """Entry point – render sidebar, header, and tabs."""

    # Sidebar (returns connectivity status + filter values)
    online, product_search, user_search, top_n = render_sidebar()

    # ── Header ───────────────────────────────────────────────────────────
    st.markdown(
        "<h1 style='text-align:center;'>"
        "📊 E-Commerce Real-Time Analytics"
        "</h1>",
        unsafe_allow_html=True,
    )
    st.markdown(
        "<p style='text-align:center;opacity:.6;margin-top:-10px;'>"
        "Powered by Redis Streams · Sorted Sets · Pub/Sub"
        "</p>",
        unsafe_allow_html=True,
    )

    if not online:
        st.error(
            "🔴 Cannot connect to Redis on localhost:6379. "
            "Please start Redis and reload the page."
        )
        st.stop()

    # Start the Pub/Sub background thread
    _start_pubsub()

    # ── Tabs ─────────────────────────────────────────────────────────────
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 Overview",
        "🏆 Products",
        "👤 Users",
        "🔥 Alerts",
        "🗺️ Heatmap",
    ])

    with tab1:
        tab_overview()
    with tab2:
        tab_products(product_search, top_n)
    with tab3:
        tab_users(user_search)
    with tab4:
        tab_alerts()
    with tab5:
        tab_heatmap()

    # ── Footer timestamp ─────────────────────────────────────────────────
    st.divider()
    st.caption(
        f"Dashboard refreshed at "
        f"**{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}**"
    )

    # ── Auto-refresh every 10 seconds ────────────────────────────────────
    time.sleep(10)
    st.rerun()


# ═══════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    main()
else:
    # Streamlit executes the script top-to-bottom; run main() directly
    main()
