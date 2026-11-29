# Power BI Dimensional Modeling & DAX Analytics Guide

**Platform:** Microsoft Power BI / Tableau / Modern BI Stacks  
**Schema Pattern:** Kimball Star Schema  
**Target Roles:** BI Developer, Data Analyst, Operations Analytics Manager

---

## 1. Enterprise Star Schema Architecture

The logistics analytics warehouse is modeled into a Star Schema with **1 centralized Fact Table** and **4 Conformed Dimension Tables**.

```mermaid
erDiagram
    dim_city ||--o{ fact_shipments : "origin_city_id"
    dim_city ||--o{ fact_shipments : "destination_city_id"
    dim_courier ||--o{ fact_shipments : "pickup_courier_id"
    dim_date ||--o{ fact_shipments : "pickup_date_key"
    dim_time_window ||--o{ fact_shipments : "pickup_time_key"

    fact_shipments {
        bigint order_id PK
        int origin_city_id FK
        int destination_city_id FK
        bigint pickup_courier_id FK
        bigint delivery_courier_id FK
        int pickup_date_key FK
        int pickup_time_key FK
        double pickup_duration_min
        double delivery_duration_min
        double total_transit_hours
        double pickup_delay_min
        int is_late_pickup
        int is_intercity
        double pickup_gps_dist_km
        double delivery_gps_dist_km
    }

    dim_city {
        int city_id PK
        string city_name
        string metropolitan_tier
        string geographic_region
        string logistics_hub_classification
    }

    dim_courier {
        bigint courier_id PK
        string base_city
        int city_id FK
        int historical_dispatches
        double historical_avg_pickup_min
        string performance_tier
    }

    dim_date {
        int date_key PK
        string full_date
        int month_number
        string month_name
        int day_of_month
        string day_of_week
        int is_weekend
    }

    dim_time_window {
        int time_key PK
        int hour_of_day
        string hour_label
        string operational_window
        int is_peak_rush
    }
```

---

## 2. Complete DAX Measure Library

Paste these formulas directly into Power BI as New Measures:

### Core Volume & Performance Measures
```dax
-- 1. Total Shipment Volume
Total Shipments = COUNT(fact_shipments[order_id])

-- 2. On-Time Delivery Rate (%)
On-Time Delivery Rate = 
1 - DIVIDE(
    CALCULATE(COUNT(fact_shipments[order_id]), fact_shipments[is_late_pickup] = 1),
    [Total Shipments],
    0
)

-- 3. Late Order Breach Count
Late Orders Count = CALCULATE(COUNT(fact_shipments[order_id]), fact_shipments[is_late_pickup] = 1)

-- 4. Late Order Breach Percentage (%)
Late Orders % = DIVIDE([Late Orders Count], [Total Shipments], 0) * 100
```

### Operational Latency & SLA Metrics
```dax
-- 5. Average First-Mile Pickup Duration (Minutes)
Avg Pickup Duration (min) = AVERAGE(fact_shipments[pickup_duration_min])

-- 6. Average Last-Mile Delivery Duration (Minutes)
Avg Delivery Duration (min) = AVERAGE(fact_shipments[delivery_duration_min])

-- 7. Average SLA Breach Latency (Minutes beyond deadline for late orders only)
Avg SLA Breach Delay (min) = 
CALCULATE(
    AVERAGE(fact_shipments[pickup_delay_min]),
    fact_shipments[is_late_pickup] = 1
)

-- 8. Inter-City Transfer Share (%)
Inter-City Volume % = 
DIVIDE(
    CALCULATE([Total Shipments], fact_shipments[is_intercity] = 1),
    [Total Shipments],
    0
) * 100
```

### Telemetry & Driver Performance
```dax
-- 9. GPS Telemetry Compliance Rate (%)
GPS Telemetry Compliance % = 
DIVIDE(
    CALCULATE([Total Shipments], NOT(ISBLANK(fact_shipments[pickup_gps_dist_km]))),
    [Total Shipments],
    0
) * 100

-- 10. Average Courier GPS Location Drift (km)
Avg GPS Drift (km) = AVERAGE(fact_shipments[pickup_gps_dist_km])

-- 11. Elite Couriers Count (Tier 1)
Elite Couriers Count = 
CALCULATE(
    DISTINCTCOUNT(dim_courier[courier_id]),
    dim_courier[performance_tier] = "Tier 1 - Elite"
)

-- 12. At-Risk Couriers Count (Tier 4)
At-Risk Couriers Count = 
CALCULATE(
    DISTINCTCOUNT(dim_courier[courier_id]),
    dim_courier[performance_tier] = "Tier 4 - SLA Risk"
)
```

---

## 3. Executive Dashboard Blueprint (4-Page Layout)

### Page 1: Executive C-Level Overview
* **Top Metric Cards:** `Total Shipments`, `On-Time Delivery %`, `Avg Pickup Duration`, `Late Orders Count`.
* **Visual 1 (Area Chart):** Daily order volume and OTD% trend across operating months (May to October).
* **Visual 2 (Choropleth Map / Bar):** Regional order distribution across Shanghai, Hangzhou, Chongqing, Yantai, and Jilin.
* **Visual 3 (Donut Chart):** Intra-City Local vs. Inter-City Transfer volume split (26.8% vs. 73.2%).

### Page 2: Route & Hub Transit Matrix
* **Visual 1 (Matrix Visual):** Origin City (Rows) vs. Destination City (Columns) showing shipment volume and average transit hours.
* **Visual 2 (Scatter Plot):** Transit Distance (km) vs. Total Transit Time (Hours), highlighting congested transfer corridors.
* **Slicers:** Metropolitan Tier, Weekend vs. Weekday.

### Page 3: Courier Fleet & SLA Compliance
* **Visual 1 (Bar Chart):** Courier volume ranking colored by Performance Tier.
* **Visual 2 (Heatmap Matrix):** Hour of Day (0-23) vs. City showing `Late Orders %` (identifies dinner rush spikes).
* **Visual 3 (Table with Data Bars):** Driver ID, Dispatches Handled, Avg Pickup Min, and SLA Breach Delay.

### Page 4: GPS Telemetry & Sensor Audit
* **Visual 1 (Gauge Chart):** Driver GPS Compliance % against 90% SLA target.
* **Visual 2 (Histogram):** Distribution of GPS drift distances (meter deviation between courier phone and recipient address).

---

## 4. Interview Cheat-Sheet: Power BI & Data Modeling

* **Q: Why use a Star Schema instead of querying the flat integrated CSV?**
  * *Answer:* A Star Schema separates numerical business events (facts) from descriptive attributes (dimensions). It eliminates data redundancy, speeds up DAX calculations via column-level VertiPaq compression, and creates an intuitive self-service interface for business stakeholders.
* **Q: What is the difference between `SUM` and `CALCULATE` in your DAX measures?**
  * *Answer:* `SUM` evaluates column values in the existing filter context. `CALCULATE` is the only DAX function capable of modifying or replacing the filter context (e.g., filtering `is_late_pickup = 1` across all dimensions).
* **Q: How does this model scale to millions of rows on Mac?**
  * *Answer:* The fact table uses compact integer surrogate keys (`city_id`, `date_key`, `time_key`), keeping memory footprints minimal while enabling sub-second filtering across millions of records.
