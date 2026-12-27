"""Live dashboard for the airline fraud pipeline (Step 5).

Reads only from Redis, which the pipeline keeps up to date:
  producer -> Kafka -> Flink (Steps 3 + 4) -> Kafka -> redis_writer.py -> Redis -> this dashboard

Run from the project root:
    streamlit run dashboard/app.py
then open http://localhost:8501
"""
import os
import time

import altair as alt
import redis
import streamlit as st

import redis_data as data

st.set_page_config(page_title="Airline fraud pipeline", page_icon="✈️", layout="wide")

# ----------------------------------------------------------------------------- sidebar
with st.sidebar:
    st.header("Settings")
    refresh_s = st.slider("Refresh every (seconds)", 2, 30, 5)
    history_min = st.slider("History (minutes)", 10, 180, 30, step=5)
    alerts_n = st.slider("Alerts to list", 5, 100, 20, step=5)
    # Defaults come from the environment on AWS (Step 8: REDIS_HOST = the ElastiCache node).
    host = st.text_input("Redis host", os.environ.get("REDIS_HOST", "localhost"))
    port = st.number_input("Redis port", value=int(os.environ.get("REDIS_PORT", "6379")), step=1)
    st.caption("Data flow: producer → Kafka → Flink → Kafka → redis_writer.py → Redis → this page")

st.title("✈️ Airline bookings & fraud — live")


@st.cache_resource
def get_client(host: str, port: int) -> redis.Redis:
    return data.connect(host, port)


r = get_client(host, int(port))


# ----------------------------------------------------------------------------- live part
# A fragment re-runs on its own every `refresh_s` seconds, without reloading the whole page.
@st.fragment(run_every=refresh_s)
def live_view() -> None:
    try:
        r.ping()
    except redis.exceptions.ConnectionError:
        st.error(f"Can't reach Redis at {host}:{port}. Is the `redis` container running? (`docker compose ps`)")
        return

    now_ms = int(time.time() * 1000)
    minutes = data.recent_minutes(r, history_min)
    if not minutes:
        st.warning("No metrics in Redis yet. Start the producer, the Step 3 Flink job and `python sinks/redis_writer.py`.")
        return

    # Freshness: how long ago did the newest minute start? More than ~2 min = something stopped.
    newest_age_s = (now_ms - minutes[0]) / 1000
    if newest_age_s > 150:
        st.warning(f"No new data for {newest_age_s / 60:.0f} minutes. Check the producer, the Flink jobs "
                   f"(http://localhost:8082) and redis_writer.py.")

    full = data.last_complete_minute(minutes, now_ms)
    airports = data.airports_for_minute(r, full) if full else None
    series = data.minute_series(r, history_min)
    prev = series[series["minute"] < data.to_local(full)].tail(1) if full else series.iloc[0:0]
    counts_1h = data.alert_counts(r, now_ms - 3_600_000)

    # ---- KPI row
    c1, c2, c3, c4 = st.columns(4)
    if full is not None and airports is not None:
        label = data.to_local(full).strftime("%H:%M")
        bookings, revenue = int(airports["bookings"].sum()), float(airports["revenue_usd"].sum())
        c1.metric(f"Bookings ({label})", f"{bookings:,}",
                  delta=None if prev.empty else int(bookings - prev["bookings"].iloc[0]))
        c2.metric(f"Revenue ({label})", f"${revenue:,.0f}",
                  delta=None if prev.empty else f"{revenue - prev['revenue_usd'].iloc[0]:,.0f}")
    else:
        c1.metric("Bookings (last full minute)", "–")
        c2.metric("Revenue (last full minute)", "–")
    c3.metric("Fraud alerts (last hour)", sum(counts_1h.values()))
    age = data.newest_alert_age_s(r)
    c4.metric("Newest alert", "–" if age is None else (f"{age:.0f} s ago" if age < 120 else f"{age / 60:.0f} min ago"))

    # ---- charts
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Bookings per minute")
        st.line_chart(series.set_index("minute")["bookings"], height=280)
        st.caption("The newest point is the minute in progress, so it is still low. "
                   "Older minutes can still change a little when late bookings arrive (Step 3).")
    with right:
        st.subheader(f"Top airports ({data.to_local(full).strftime('%H:%M')})" if full else "Top airports")
        if airports is not None and not airports.empty:
            chart = (alt.Chart(airports.head(10))
                     .mark_bar()
                     .encode(x=alt.X("bookings:Q", title="bookings"),
                             y=alt.Y("airport:N", sort="-x", title=None),     # busiest airport on top
                             tooltip=["airport", "bookings", alt.Tooltip("revenue_usd:Q", format="$,.0f")])
                     .properties(height=280))
            st.altair_chart(chart, use_container_width=True)

    # ---- fraud
    st.subheader("Fraud alerts")
    k1, k2, k3 = st.columns(3)
    for col, rule in zip((k1, k2, k3), data.RULES):
        col.metric(rule.replace("_", " ").title() + " (1 h)", counts_1h[rule])
    alerts = data.recent_alerts(r, alerts_n)
    if alerts.empty:
        st.info("No alerts yet. Is the Step 4 Flink job running?")
    else:
        st.dataframe(
            alerts,
            hide_index=True,
            use_container_width=True,
            column_config={
                "time": "Booked at",
                "rule": "Rule",
                "card_id": "Card",
                "amount_usd": st.column_config.NumberColumn("Amount", format="$%.2f"),
                "details": "Why",
                "latency_s": st.column_config.NumberColumn("Detected after", format="%d s",
                                                           help="detected_at − event time of the booking"),
            },
        )
    st.caption(f"Updated {time.strftime('%H:%M:%S')} · refreshes every {refresh_s} s")


live_view()
