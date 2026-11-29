# Supply Chain & Logistics Analytics — Data Dictionary

**Dataset Benchmark:** Baidu / Cainiao Last-Mile Delivery (LaDe) Benchmark  
**Geographic Coverage:** Hangzhou, Shanghai, Chongqing, Yantai, Jilin (China)  
**Time Coverage:** Seasonal operating period (May 1 to October 31)  
**Coordinate Reference System:** WGS84 Geographic Coordinates (Latitude / Longitude in degrees)

---

## 1. Overview of Data Layers

The pipeline structures logistics data into three primary layers:
1. **Raw Storage (`data/raw/`):** Immutable source Parquet files directly from the dispatch system.
2. **Clean Event Datasets (`data/processed/`):** Quality-filtered and enriched stage-specific records (`pickup_clean.parquet` and `delivery_clean.parquet`).
3. **Integrated Order Lifecycle (`data/processed/orders_integrated.parquet`):** 1-to-1 unified table joining first-mile pickup with last-mile delivery on `order_id`.

---

## 2. Integrated Orders Table (`data/processed/orders_integrated.parquet`)

This table represents the end-to-end operational lifecycle of customer packages from pickup dispatch to delivery completion.

| Field Name | Type | Nullable | Example | Description & Engineering Semantics |
| :--- | :--- | :--- | :--- | :--- |
| `order_id` | `int64` | No | `3322376` | Unique customer order identifier. Serves as the primary key. |
| `origin_city` | `string` | No | `"Hangzhou"` | Metropolitan area where the package was collected by a pickup courier. |
| `destination_city`| `string` | No | `"Jilin"` | Metropolitan area where the package was delivered to the final customer. |
| `is_intercity` | `int8` | No | `1` | Binary flag: `1` if package moved between cities (`origin_city != destination_city`), `0` if intra-city delivery. |
| `pickup_region_id`| `int64` | No | `12` | Dispatch routing zone / hub ID for collection. |
| `delivery_region_id`| `int64`| No | `31` | Delivery routing zone / hub ID for drop-off. |
| `pickup_courier_id` | `int64`| No | `393` | Unique identifier of the courier performing package collection. |
| `delivery_courier_id`| `int64`| No | `4849` | Unique identifier of the courier executing final delivery. |
| `pickup_accept_time` | `string`| No | `"2023-08-21 16:30:00"` | Timestamp when pickup courier accepted the collection dispatch. |
| `pickup_time` | `string` | No | `"2023-08-21 16:38:00"` | Actual recorded timestamp when the package was picked up. |
| `time_window_start` | `string` | No | `"2023-08-21 17:00:00"` | Opening boundary of scheduled customer pickup window. |
| `time_window_end` | `string` | No | `"2023-08-21 19:00:00"` | Closing SLA deadline for scheduled pickup window. |
| `pickup_duration_min` | `float64`| No | `8.0` | Duration in minutes from dispatch acceptance to collection completion: `(pickup_time - pickup_accept_time)`. |
| `pickup_delay_min` | `float64`| No | `-82.0` | Lateness against scheduled window deadline in minutes: `(pickup_time - time_window_end)`. Negative indicates on-time completion prior to deadline. |
| `is_late_pickup` | `int8` | No | `0` | Binary SLA breach flag: `1` if `pickup_delay_min > 0`, else `0`. |
| `pickup_lat` | `float64`| No | `44.41705` | Planned WGS84 latitude of pickup address. Valid range: `[18.0, 54.0]`. |
| `pickup_lng` | `float64`| No | `126.96093` | Planned WGS84 longitude of pickup address. Valid range: `[73.0, 135.0]`. |
| `pickup_gps_dist_km` | `float64`| Yes | `0.142` | Haversine distance in kilometers between planned pickup address and observed courier GPS coordinate at pickup. Null if GPS was offline. |
| `delivery_accept_time`| `string`| No | `"2023-09-25 08:08:00"`| Timestamp when delivery courier accepted drop-off dispatch. |
| `delivery_time` | `string`| No | `"2023-09-25 11:32:00"`| Actual recorded timestamp when package was delivered to recipient. |
| `delivery_duration_min`| `float64`| No | `204.0` | Duration in minutes from delivery acceptance to delivery: `(delivery_time - delivery_accept_time)`. |
| `delivery_lat` | `float64`| No | `43.84112` | Planned WGS84 latitude of delivery destination. |
| `delivery_lng` | `float64`| No | `126.56526` | Planned WGS84 longitude of delivery destination. |
| `delivery_gps_dist_km`| `float64`| Yes | `0.089` | Haversine distance in kilometers between planned delivery address and courier GPS coordinate at drop-off. |
| `total_transit_min` | `float64`| Yes | `49614.0` | Elapsed operational time in minutes from pickup completion to delivery: `(delivery_time - pickup_time)`. |
| `pickup_ds` | `int64` | No | `821` | Pickup date partition key in `MMDD` format (e.g. `821` = August 21). |
| `delivery_ds` | `int64` | No | `925` | Delivery date partition key in `MMDD` format (e.g. `925` = September 25). |

---

## 3. Clean Pickup Dataset (`data/processed/pickup_clean.parquet`)

Represents all first-mile package pickup dispatches.

| Field Name | Type | Example | Description |
| :--- | :--- | :--- | :--- |
| `order_id` | `int64` | `2444404` | Unique order identifier. |
| `region_id` | `int64` | `9` | Regional dispatch hub ID. |
| `city` | `string` | `"Hangzhou"` | Metropolitan area. |
| `courier_id` | `int64` | `393` | Courier identifier. |
| `accept_time` | `string` | `"2023-08-21 16:30:00"` | Courier dispatch acceptance timestamp. |
| `time_window_start`| `string` | `"2023-08-21 17:00:00"` | Promised pickup window opening. |
| `time_window_end` | `string` | `"2023-08-21 19:00:00"` | Promised pickup window deadline. |
| `lat`, `lng` | `float64`| `44.41705, 126.96093` | Planned pickup geographic coordinates. |
| `aoi_id` | `int64` | `12` | Area of Interest (building/complex ID). |
| `aoi_type` | `int64` | `14` | Classified building category (e.g., residential, commercial). |
| `pickup_time` | `string` | `"2023-08-21 16:38:00"` | Actual pickup completion timestamp. |
| `pickup_duration_min`| `float64`| `8.0` | Elapsed duration in minutes from acceptance to pickup. |
| `pickup_delay_min` | `float64`| `-82.0` | Lateness against `time_window_end` in minutes. |
| `is_late_pickup` | `int8` | `0` | Flag: `1` if pickup completed after deadline. |
| `has_pickup_gps` | `int8` | `1` | Flag: `1` if device captured valid GPS coordinate at pickup. |
| `pickup_gps_dist_km`| `float64`| `0.142` | Great-circle distance between planned address and courier GPS. |
| `ds` | `int64` | `821` | Date integer partition (`MMDD`). |

---

## 4. Clean Delivery Dataset (`data/processed/delivery_clean.parquet`)

Represents all last-mile package delivery completions.

| Field Name | Type | Example | Description |
| :--- | :--- | :--- | :--- |
| `order_id` | `int64` | `3322376` | Unique order identifier. |
| `region_id` | `int64` | `31` | Delivery dispatch zone ID. |
| `city` | `string` | `"Shanghai"` | Delivery metropolitan area. |
| `courier_id` | `int64` | `4849` | Courier identifier. |
| `lat`, `lng` | `float64`| `43.84112, 126.56526` | Planned delivery destination coordinates. |
| `aoi_id` | `int64` | `94` | Area of Interest ID. |
| `aoi_type` | `int64` | `14` | Building classification. |
| `accept_time` | `string` | `"2023-09-25 08:08:00"` | Delivery task acceptance timestamp. |
| `delivery_time` | `string` | `"2023-09-25 11:32:00"` | Delivery drop-off completion timestamp. |
| `delivery_duration_min`| `float64`| `204.0` | Elapsed duration in minutes from acceptance to delivery. |
| `has_delivery_gps` | `int8` | `1` | Flag: `1` if courier GPS device was active at drop-off. |
| `delivery_gps_dist_km`| `float64`| `0.089` | Distance between destination coordinates and delivery GPS. |
| `ds` | `int64` | `925` | Date integer partition (`MMDD`). |

---

## 5. Cleaning Rules & Exclusions Reference

| Rule | Threshold / Condition | Excluded Action | Business Rationale |
| :--- | :--- | :--- | :--- |
| **Geographic Boundary** | `lat < 18.0` or `lat > 54.0` or `lng < 73.0` or `lng > 135.0` | Row dropped | Coordinate is outside the geographic territory of mainland China (corrupt sensor reading or test beacon). |
| **Chronological Inversion** | `pickup_time < accept_time` or `delivery_time < accept_time` | Row dropped | Negative duration indicates inverted timestamps or client clock drift. |
| **Extreme Outliers** | `duration > 1,440.0` minutes (24 hours) | Row dropped | Stale or abandoned dispatch tasks that skew statistical metrics. |
| **Missing Primary Key** | `order_id` is null or NaN | Row dropped | Unidentifiable order cannot participate in tracking or relational joins. |
| **Missing GPS Telemetry** | `pickup_gps_lat` or `lng` is null | Imputed as null; flagged with `has_gps = 0` | Courier mobile device had GPS disabled or lacked satellite lock indoors. Record retained for volume and duration analytics. |
