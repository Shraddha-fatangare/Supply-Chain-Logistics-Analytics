"""
streaming/dashboard.py
Phase 7E: Real-time logistics analytics dashboard.

Features:
- Auto-refreshing live dashboard powered by Streamlit & Plotly
- Reads live metrics directly from data/streaming/live_metrics.json
- Displays live throughput, active order lifecycles, and duration stats
- Real-time event stream table
- Visualizes event breakdown and city activity
- SLA late-delivery monitoring banner.
"""

import json
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(
    page_title="Live Logistics Stream Dashboard",
    page_icon="🚚",
    layout="wide"
)

# Custom CSS styling
st.markdown("""
<style>
.block-container {padding-top: 1.5rem; padding-bottom: 2rem;}
[data-testid="stMetric"] {
    background: #F8FAFC;
    border: 1px solid #E2E8F0;
    padding: 16px;
    border-radius: 10px;
}
div[data-testid="stMetric"] label {color: #64748B; font-weight: 500;}
div[data-testid="stMetric"] div {font-weight: 700;}
.alert-banner {
    padding: 12px 18px;
    border-radius: 8px;
    background-color: #FEF2F2;
    border: 1px solid #F87171;
    color: #991B1B;
    margin-bottom: 1rem;
}
</style>
""", unsafe_allow_html=True)


def load_live_metrics(metrics_file: Path):
    if not metrics_file.exists():
        return None
    try:
        with open(metrics_file, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def main():
    project_root = Path(__file__).resolve().parent.parent
    metrics_file = project_root / "data" / "streaming" / "live_metrics.json"

    # Sidebar controls
    with st.sidebar:
        st.title("🚚 Stream Controls")
        st.caption("Real-Time Logistics Telemetry Engine")
        st.divider()

        auto_refresh = st.toggle("Auto-Refresh Dashboard", value=True)
        refresh_interval = st.slider("Refresh Interval (seconds)", min_value=1, max_value=10, value=2)

        st.divider()
        st.subheader("Architecture")
        st.caption("**Source:** Historical Replay / Live API")
        st.caption("**Transport:** Apache Kafka / Pipe")
        st.caption("**Processing:** Python State Machine")
        st.caption("**Storage:** JSONL Event Store")
        st.divider()

        if st.button("Manual Refresh"):
            st.rerun()

    st.title("⚡ Real-Time Logistics Operations Dashboard")
    st.write("Live operational monitoring powered by event streaming, order-state tracking, and real-time metric computation.")

    metrics = load_live_metrics(metrics_file)

    if not metrics or metrics.get("total_events", 0) == 0:
        st.warning("⚠️ No streaming events detected yet. Start the producer and consumer to see live data flow:")
        st.code("""
# Terminal 1: Start Consumer
python3 streaming/consumer.py

# Terminal 2: Start Producer
python3 streaming/producer.py --rate 15 --max-events 200
        """)
        if auto_refresh:
            time.sleep(refresh_interval)
            st.rerun()
        st.stop()

    # SLA Alert banner if late deliveries exist
    if metrics.get("late_delivery_alerts", 0) > 0:
        st.markdown(f"""
        <div class="alert-banner">
            ⚠️ <b>SLA Breach Alert:</b> {metrics['late_delivery_alerts']} delivery orders exceeded maximum threshold duration (>6 hours).
        </div>
        """, unsafe_allow_html=True)

    # Top KPI Metrics row
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Events Processed", f"{metrics['total_events']:,}", f"{metrics['events_per_minute']} / min")
    col2.metric("Active In-Progress", f"{metrics['orders_in_progress']:,}", "Lifecycle open")
    col3.metric("Deliveries Completed", f"{metrics['completed_deliveries']:,}", "Last-mile drop-off")
    col4.metric("Avg Delivery Duration", f"{metrics['avg_delivery_duration_min']} min", "Actual transit")
    col5.metric("Deduplicated / Invalid", f"{metrics['duplicate_events']} / {metrics['invalid_events']}", "Quarantined")

    st.divider()

    # Visualizations
    chart_col1, chart_col2 = st.columns([1.2, 1])

    with chart_col1:
        st.subheader("City-wise Real-Time Activity")
        city_data = metrics.get("city_activity", {})
        if city_data:
            df_city = pd.DataFrame(list(city_data.items()), columns=["City", "Events"]).sort_values("Events", ascending=True)
            fig_bar = px.bar(
                df_city, x="Events", y="City", orientation="h",
                text="Events", color="Events",
                color_continuous_scale=["#93C5FD", "#1D4ED8"]
            )
            fig_bar.update_layout(
                template="plotly_white",
                coloraxis_showscale=False,
                margin=dict(l=10, r=20, t=10, b=10),
                height=300
            )
            st.plotly_chart(fig_bar, use_container_width=True)
        else:
            st.info("Awaiting city telemetry...")

    with chart_col2:
        st.subheader("Event Lifecycle Distribution")
        type_data = metrics.get("event_types", {})
        if type_data:
            df_types = pd.DataFrame(list(type_data.items()), columns=["Event Type", "Count"])
            fig_pie = px.pie(
                df_types, names="Event Type", values="Count",
                hole=0.45,
                color_discrete_sequence=["#3B82F6", "#10B981", "#8B5CF6"]
            )
            fig_pie.update_layout(
                template="plotly_white",
                margin=dict(l=10, r=10, t=10, b=10),
                height=300
            )
            st.plotly_chart(fig_pie, use_container_width=True)

    # Live Event Stream Table
    st.subheader("📡 Live Ingested Events Stream (Latest 20)")
    recent = metrics.get("recent_events", [])
    if recent:
        df_recent = pd.DataFrame(recent)
        st.dataframe(
            df_recent[["event_id", "order_id", "event_type", "city", "courier_id", "event_time", "source"]],
            hide_index=True,
            use_container_width=True
        )

    st.caption(f"Last heartbeat timestamp: {metrics.get('timestamp')} | Data persistence: `data/streaming/events_store/`")

    # Auto-refresh loop
    if auto_refresh:
        time.sleep(refresh_interval)
        st.rerun()


if __name__ == "__main__":
    main()
