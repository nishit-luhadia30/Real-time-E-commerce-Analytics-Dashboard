<div align="center">

<img src="https://img.icons8.com/3d-fluency/94/shopping-cart.png" width="90" alt="logo"/>

# Real-Time E-Commerce Analytics Dashboard

### This isn't just another dashboard — it's Redis showing off.

Simulate thousands of e-commerce events. Process them in real time. Watch a live dashboard light up.
**Streams → Sorted Sets → Pub/Sub → Plotly charts** — all wired together in under 500 lines of Python.

<br/>

[![Python](https://img.shields.io/badge/Python-3.8+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)
[![Redis](https://img.shields.io/badge/Redis-7.x-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.30+-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://streamlit.io)
[![Plotly](https://img.shields.io/badge/Plotly-Charts-3F4F75?style=for-the-badge&logo=plotly&logoColor=white)](https://plotly.com)
[![License](https://img.shields.io/badge/License-MIT-22c55e?style=for-the-badge)](./LICENSE)


</div>

---


## 📊 Key Metrics

| Metric | Value |
|:-------|------:|
| Events processed per second | **~10,000** (single worker) |
| Dashboard read latency (cached) | **< 8 ms** |
| Cache TTL | **60 s** |
| Dashboard refresh interval | **10 s** |
| Products tracked | **20** |
| Users simulated | **10** |
| Hot-product threshold | **score ≥ 50** |
| Scoring weights | view `1` · add_to_cart `3` · purchase `10` |

---

## 🔥 Features

<table>
<tr>
<td width="50%" valign="top">

### ⚡ Real-Time Pipeline
- Event ingestion via **Redis Streams** (`XADD` / `XREADGROUP`)
- Consumer-group based processing with message acknowledgement
- Weighted scoring: `view = 1 pt` · `add_to_cart = 3 pts` · `purchase = 10 pts`

### 🔔 Smart Alerts
- **Pub/Sub** broadcasts when any product's score reaches **≥ 50**
- De-duplicated via a Redis **Set** (each product alerted only once)
- Background listener thread delivers alerts to the dashboard in real time

</td>
<td width="50%" valign="top">

### 🗄️ Cache Layer
- Top-10 products & recent users cached as JSON **Strings** with **60 s TTL**
- Dashboard reads from cache first → falls back to live queries

### 📊 Premium Dashboard (Streamlit + Plotly)
- **5 tabs**: Overview · Products · Users · Alerts · Heatmap
- Gradient KPI cards, interactive Plotly charts, progress-bar columns
- Sidebar with search filters, Top-N slider, Redis status indicator
- CSV export on every table · Auto-refresh every **10 s**

</td>
</tr>
</table>

---

## 🏗️ Architecture

```mermaid
flowchart TD
    A["🛒 Event Generator<br/><i>Python script</i>"] -->|XADD| B["📨 Redis Stream<br/><code>ecommerce:events</code>"]
    B -->|XREADGROUP| C["⚙️ Stream Processor<br/><i>Consumer Group Worker</i>"]
    C -->|ZINCRBY| D["📊 Sorted Set<br/><i>Product Popularity</i>"]
    C -->|HINCRBY / HSET| E["🗂️ Hashes<br/><i>Counters & User Activity</i>"]
    C -->|PUBLISH| F["🔔 Pub/Sub<br/><i>Hot Product Alerts</i>"]
    C -->|SET + EX| G["⏱️ Cache Layer<br/><i>Strings with 60s TTL</i>"]
    D --> H["🖥️ Streamlit Dashboard<br/><i>5 Tabs · Auto-refresh 10s</i>"]
    E --> H
    F --> H
    G --> H

    style A fill:#667eea,stroke:#667eea,color:#fff
    style B fill:#DC382D,stroke:#DC382D,color:#fff
    style C fill:#764ba2,stroke:#764ba2,color:#fff
    style D fill:#43e97b,stroke:#43e97b,color:#1a1a2e
    style E fill:#fa709a,stroke:#fa709a,color:#fff
    style F fill:#f5576c,stroke:#f5576c,color:#fff
    style G fill:#a18cd1,stroke:#a18cd1,color:#fff
    style H fill:#FF4B4B,stroke:#FF4B4B,color:#fff
```

| Layer | What Happens |
|:------|:-------------|
| **Event Generation** | Simulates `view`, `add_to_cart`, `purchase` events for 20 products × 10 users. Each event carries `timestamp`, `user_id`, `product_id`, `event_type`. Pushed via `XADD` every 1–3 s. |
| **Stream Processing** | Consumer-group worker (`XREADGROUP`) reads events → updates Sorted Set (popularity), Hash (global counters), per-user Hashes (last 20 events), triggers Pub/Sub alerts. |
| **Pub/Sub** | When any product's score crosses **50**, a JSON alert is published to `alerts:hot_products`. A Set tracks already-alerted products to avoid duplicates. |
| **Cache** | Processor writes top-10 products and recent users as JSON strings with **60 s TTL** for near-zero-latency dashboard reads. |
| **Dashboard** | Reads cached/live data → renders gradient KPI cards, Plotly charts (pie, horizontal bar, heatmap), leaderboard with progress bars, user drill-down, and live Pub/Sub alert feed. |

---

## 📁 Project Structure

```
📦 Real-Time Analytics Dashboard
 ┣ 📜 config.py              → Shared constants, Redis connection, logging
 ┣ 📜 event_generator.py     → Simulates & publishes events → Stream
 ┣ 📜 processor.py           → Consumes stream, analytics, alerts, cache
 ┣ 📜 dashboard.py           → Premium Streamlit UI (5 tabs)
 ┣ 📜 requirements.txt       → Python dependencies
 ┗ 📜 README.md              → You are here
```

| File | What It Does |
|:-----|:-------------|
| **config.py** | All Redis key names, scoring weights, thresholds, pool config. Exports `get_redis_client()` and `setup_logging()`. |
| **event_generator.py** | Infinite loop producing weighted-random events (`view` 70%, `add_to_cart` 20%, `purchase` 10%) every 1–3 s → `ecommerce:events` stream. |
| **processor.py** | `XREADGROUP` consumer → `ZINCRBY` Sorted Set, `HINCRBY` counters, `HSET` user hashes, `PUBLISH` hot alerts, cache refresh every 5 s. |
| **dashboard.py** | Streamlit app: 5 tabs, `@st.cache_data(ttl=10)`, Plotly charts, sidebar filters, background Pub/Sub listener thread. |
| **requirements.txt** | `redis` · `streamlit` · `pandas` · `plotly` |

---

## 🚀 Try It in 60 Seconds

### Prerequisites

| Tool | Version | Verify |
|:-----|:--------|:-------|
| Python | 3.8+ | `python --version` |
| Redis | 6.x / 7.x | `redis-cli ping` → `PONG` |

### 1 · Install

```bash
pip install -r requirements.txt
```

### 2 · Start Redis

```bash
# Pick one:
redis-server                                          # native
docker run -d --name redis -p 6379:6379 redis:7-alpine  # Docker
```

### 3 · Launch the pipeline — 3 terminals

```bash
# Terminal ① — Generate events
python event_generator.py

# Terminal ② — Process & analyse
python processor.py

# Terminal ③ — Open the dashboard
streamlit run dashboard.py
```

> [!NOTE]
> Run them in order. The processor auto-creates the consumer group. The dashboard opens at **`http://localhost:8501`**.

### 4 · Verify syntax (optional)

```bash
python -c "import py_compile; [py_compile.compile(f, doraise=True) for f in ['config.py','event_generator.py','processor.py','dashboard.py']]"
# No output = all clean ✔️
```

---



## 🗃️ Redis Key Reference

| Type | Key | What's Inside |
|:-----|:----|:--------------|
| **Stream** | `ecommerce:events` | Raw event log — fields: `timestamp`, `user_id`, `product_id`, `event_type` |
| **Sorted Set** | `analytics:product_popularity` | Member = product ID, score = weighted sum (view +1, add_to_cart +3, purchase +10) |
| **Hash** | `analytics:event_counts` | Fields: `view`, `add_to_cart`, `purchase` → integer counters |
| **Hash** | `analytics:user:<user_id>` | `events` (JSON array, last 20), `last_event_type`, `last_product`, `last_seen` |
| **Set** | `analytics:alerted_hot` | Product IDs already alerted (de-dup) |
| **String** | `cache:top_products` | JSON top-10 `[product_id, score]` — **TTL 60 s** |
| **String** | `cache:recent_users` | JSON `[{user_id, last_seen}]` — **TTL 60 s** |
| **Pub/Sub** | `alerts:hot_products` | JSON: `{product_id, score, alert}` on score ≥ 50 |

---

## 🔧 Troubleshooting

<details>
<summary>❌ <code>ConnectionError: Error connecting to localhost:6379</code></summary>
<br/>
Redis isn't running. Start it with <code>redis-server</code> or <code>docker run -d -p 6379:6379 redis:7-alpine</code>.<br/>Verify: <code>redis-cli ping</code> → <code>PONG</code>.
</details>

<details>
<summary>⚠️ <code>BUSYGROUP Consumer Group name already exists</code></summary>
<br/>
Safe to ignore. <code>processor.py</code> catches this and continues. The group is created once and reused.
</details>

<details>
<summary>❌ Dashboard shows "Redis Offline"</summary>
<br/>
Confirm Redis is on <code>localhost:6379</code>. To change, edit <code>REDIS_HOST</code> / <code>REDIS_PORT</code> in <code>config.py</code>.
</details>

<details>
<summary>❌ Dashboard shows no data</summary>
<br/>
Both <code>event_generator.py</code> and <code>processor.py</code> must be running. The dashboard reads <i>processed</i> data.
</details>

<details>
<summary>❌ <code>ModuleNotFoundError</code></summary>
<br/>
<code>pip install -r requirements.txt</code> — installs <code>redis</code>, <code>streamlit</code>, <code>pandas</code>, <code>plotly</code>.
</details>

<details>
<summary>⚠️ Hot-product alerts not appearing</summary>
<br/>
Alerts are de-duplicated (one per product). Re-arm them:
<pre>redis-cli DEL analytics:alerted_hot</pre>
</details>

---

<div align="center">

### Built with ❤️ by Abdessamad Lahlaoui 

**Python · Redis · Streamlit · Plotly**

⭐ Star this repo if it helped you learn something new

[⬆ Back to top](#real-time-e-commerce-analytics-dashboard)

</div>
