# Step 5 — Live dashboard

**Goal:** a web page that shows the pipeline's output live: bookings and revenue per minute,
the busiest airports, and the fraud-alert feed. It reads only from Redis.

Time: about 30 minutes.

```
producer → Kafka → Flink (Steps 3 + 4) → Kafka → redis_writer.py → Redis → dashboard (Streamlit)
```

---

## What's on the page

| Panel | Redis keys it reads | Notes |
|---|---|---|
| **Bookings / Revenue (last full minute)** with change vs. the minute before | `top:{minute}`, `metrics:{minute}:{airport}` | Uses the newest minute that has **ended**, because the current minute is still filling up |
| **Fraud alerts (last hour)** and per-rule counts | `alerts:rule:{rule}` (`ZCOUNT` by event time) | |
| **Newest alert** | `alerts:timeline` | |
| **Bookings per minute** (line chart) | `minutes` + `top:{minute}` | The last point is the minute in progress, so it dips |
| **Top airports** (bar chart) | `top:{minute}` + `metrics:...` | Busiest airport on top |
| **Alert feed** (table) | `alerts:timeline` + `alert:{id}` | "Detected after" = `detected_at − event time`, about 10 s (the watermark delay) |

A warning appears if no new minute has arrived for more than about 2.5 minutes. That usually means
the producer, a Flink job or `redis_writer.py` has stopped.

## Files

```
dashboard/app.py          the page layout (Streamlit)
dashboard/redis_data.py   the Redis queries, one small function per panel
dashboard/requirements.txt
```

`redis_data.py` is worth reading next to `sinks/redis_writer.py`: the writer **designs** the keys,
the dashboard **reads** them, each with a single fast lookup. In Redis you design keys for the
reads you need, not like tables in SQL.

## 1. Install and run

With the pipeline running (producer, both Flink jobs, `redis_writer.py`):

```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

The browser opens **http://localhost:8501**. The page updates itself every 5 seconds. The
sidebar sets the refresh rate, the history length and the number of alerts listed.

## 2. How the auto-refresh works

```python
@st.fragment(run_every=refresh_s)
def live_view():
    ...
```

A Streamlit **fragment** is a part of the page that re-runs on its own timer. Only the data
section reloads; the sidebar keeps its state. Each refresh is just a handful of Redis reads, so
even a 2-second refresh is cheap.

## 3. Things to try

1. **Stop the producer.** Within about 3 minutes the "no new data" warning appears, and the chart stops growing.
2. **Fraud burst:** restart the producer with `--fraud-every 20` and watch the alert counts climb.
3. **Late corrections:** keep an eye on an older minute in the line chart. When a late booking arrives, Flink updates that minute and the point moves slightly (Step 3's updating aggregation in action).

## 4. For your README / resume

A 20–30 second screen recording of this page updating is the best way to show the project.
On a Mac: **Cmd + Shift + 5** → *Record Selected Portion*. Convert it to a GIF (for example with
`ffmpeg -i demo.mov -vf "fps=10,scale=1000:-1" demo.gif`) and add it to the README with
`![demo](docs/demo.gif)`.

## Troubleshooting

| Problem | Fix |
|---|---|
| "Can't reach Redis at localhost:6379" | `docker compose ps`: is `redis` running? |
| "No metrics in Redis yet" | Is `redis_writer.py` running, and the Step 3 job? |
| No alerts | Is the Step 4 job running? (Flink UI, http://localhost:8082) |
| Port 8501 already in use | `streamlit run dashboard/app.py --server.port 8502` |

**Next:** Step 6 starts the AWS part. Terraform creates the cloud resources, and the raw events get archived to S3.
