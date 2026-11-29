"""
streaming/event_schema.py
Phase 7A: Formal event schema, data validation, and serialization for logistics events.
"""

from dataclasses import dataclass, asdict
from datetime import datetime
from typing import Optional, Dict, Any, Tuple
import json

VALID_EVENT_TYPES = {"order_accepted", "pickup_completed", "delivery_completed"}
VALID_SOURCE_TYPES = {"historical_replay", "live_feed"}

LAT_MIN, LAT_MAX = 18.0, 54.0
LNG_MIN, LNG_MAX = 73.0, 135.0


@dataclass
class LogisticsEvent:
    event_id: str
    order_id: int
    event_type: str
    event_time: str
    ingestion_time: str
    city: str
    courier_id: int
    source_type: str
    lat: Optional[float] = None
    lng: Optional[float] = None
    metadata: Optional[Dict[str, Any]] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "LogisticsEvent":
        return cls(
            event_id=str(data["event_id"]),
            order_id=int(data["order_id"]),
            event_type=str(data["event_type"]),
            event_time=str(data["event_time"]),
            ingestion_time=str(data["ingestion_time"]),
            city=str(data["city"]),
            courier_id=int(data["courier_id"]),
            source_type=str(data.get("source_type", "historical_replay")),
            lat=float(data["lat"]) if data.get("lat") is not None else None,
            lng=float(data["lng"]) if data.get("lng") is not None else None,
            metadata=data.get("metadata") or {}
        )


def validate_event(raw_data: Any) -> Tuple[bool, Optional[LogisticsEvent], str]:
    """
    Validates incoming raw event data.
    Returns: (is_valid, LogisticsEvent or None, rejection_reason)
    """
    if isinstance(raw_data, (bytes, str)):
        try:
            raw_data = json.loads(raw_data)
        except Exception as e:
            return False, None, f"JSON decode error: {str(e)}"

    if not isinstance(raw_data, dict):
        return False, None, "Payload must be a JSON object"

    # Required fields
    required = ["event_id", "order_id", "event_type", "event_time", "city", "courier_id"]
    for field in required:
        if field not in raw_data or raw_data[field] is None:
            return False, None, f"Missing required field: {field}"

    # Validate event_type
    etype = str(raw_data["event_type"]).strip()
    if etype not in VALID_EVENT_TYPES:
        return False, None, f"Invalid event_type '{etype}'. Must be one of {VALID_EVENT_TYPES}"

    # Validate source_type
    stype = str(raw_data.get("source_type", "historical_replay")).strip()
    if stype not in VALID_SOURCE_TYPES:
        return False, None, f"Invalid source_type '{stype}'. Must be one of {VALID_SOURCE_TYPES}"

    # Validate timestamp format
    etime = str(raw_data["event_time"]).strip()
    try:
        datetime.strptime(etime, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return False, None, f"Invalid event_time '{etime}'. Expected format: YYYY-MM-DD HH:MM:SS"

    # Validate coordinates if present
    lat = raw_data.get("lat")
    lng = raw_data.get("lng")
    if lat is not None and lng is not None:
        try:
            lat = float(lat)
            lng = float(lng)
            if not (LAT_MIN <= lat <= LAT_MAX and LNG_MIN <= lng <= LNG_MAX):
                return False, None, f"Coordinates ({lat}, {lng}) outside mainland boundaries"
        except (ValueError, TypeError):
            return False, None, "Coordinates must be numerical"

    try:
        event = LogisticsEvent.from_dict(raw_data)
        return True, event, ""
    except Exception as e:
        return False, None, f"Event creation failed: {str(e)}"
