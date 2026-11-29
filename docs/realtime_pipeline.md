# Real-Time Logistics Event Pipeline Documentation

**Component:** Real-Time Event Telemetry & Analytics  
**Technologies:** Apache Kafka (KRaft Mode), Python (Async Producer/Consumer), Streamlit, Plotly, JSONL Event Store

---

## 1. Streaming Architecture

The real-time streaming pipeline continuously ingests, validates, processes, and visualizes logistics events.

```
Historical Replay Parquet ──┐
                            ├──> streaming/producer.py ──> [Apache Kafka: logistics-events]
Live External API Feeds  ───┘                                      │
                                                                   ▼
                                                         streaming/consumer.py
                                                                   │
                                ┌──────────────────────────────────┴──────────────────────────────────┐
                                ▼                                                                     ▼
                   data/streaming/events_store/                                          data/streaming/live_metrics.json
                   (Rotating JSONL Archive)                                                   (Live State Checkpoint)
                                                                                                      │
                                                                                                      ▼
                                                                                             streaming/dashboard.py
                                                                                             (Auto-refreshing UI)
```

---

## 2. Event Model & Lifecycle States

### Schema (`streaming/event_schema.py`)
Each event follows a validated JSON contract:
- `event_id`: Unique identifier (`evt-<order_id>-<stage>`).
- `order_id`: Associated package order identifier.
- `event_type`: Lifecycle milestone (`order_accepted`, `pickup_completed`, `delivery_completed`).
- `event_time`: Original operational timestamp (`YYYY-MM-DD HH:MM:SS`).
- `ingestion_time`: Telemetry ingestion timestamp.
- `city`: Operating metropolitan area.
- `courier_id`: Assigned driver identifier.
- `lat` / `lng`: WGS84 GPS coordinates (validated against bounding box).
- `source_type`: Data provenance (`historical_replay` or `live_feed`).

### Order State Machine (`streaming/metrics.py`)
Orders transition through three states:
1. `order_accepted` -> State: `in_progress` (starts SLA timer).
2. `pickup_completed` -> State: `in_transit`.
3. `delivery_completed` -> State: `delivered` (computes delivery duration).

**Resilience Features:**
- **Deduplication:** Maintains an in-memory set of processed `event_id`s. Duplicate events are counted and dropped before state updates.
- **Out-of-Order Handling:** If `delivery_completed` arrives before `order_accepted`, the order is marked delivered without crashing.
- **Quarantine Storage:** Schema-violating or malformed payloads are written to `data/streaming/rejected/rejected_events.jsonl`.

---

## 3. Producer Operation (`streaming/producer.py`)

### Modes
- **Mode 1: Historical Replay (Default):** Replays verified events from `data/staging/orders_sample.parquet` or `data/processed/orders_integrated.parquet`.
- **Mode 2: Genuine External Live Source:** Interface stub available for authorized external logistics webhooks / GPS trackers.

### Execution Command
```bash
# Replay 200 events at 15 events/second with anomaly testing
python3 streaming/producer.py --rate 15 --max-events 200 --inject-dupes --inject-invalids
```

---

## 4. Consumer Operation (`streaming/consumer.py`)

The consumer continuously reads events, computes metrics, and appends records:
```bash
# Start consumer (stops automatically after 5 seconds of idle stream)
python3 streaming/consumer.py --max-idle 5
```

---

## 5. Live Streamlit Dashboard (`streaming/dashboard.py`)

Launch the real-time operational dashboard:
```bash
streamlit run streaming/dashboard.py
```

### Dashboard Features
- **Live KPIs:** Total Events, Events/Minute throughput, Active In-Progress orders, Deliveries Completed, Average Duration.
- **Visual Analytics:** City-wise volume breakdown and event-type lifecycle distribution.
- **Live Feed:** Table displaying the latest 20 processed events.
- **SLA Alerts:** Highlights orders exceeding delivery thresholds.
