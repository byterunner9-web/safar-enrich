"""safar-enrich — stateless Condense custom transform.

First stage of the SAFAR SYNC pipeline. Everything entering the platform goes
through here so the stateful stage can trust its input:

* rejects malformed / unlocatable events (counted, not crashed on)
* guarantees an `event_id` and `ts` on every record
* normalises severity and category vocabularies
* attaches a geocell and schema version for downstream windowing
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from geoutils import cell_id

SCHEMA_VERSION = "1.0"
VALID_TYPES = {
    "gps",
    "trip_status",
    "road_report",
    "parking_update",
    "breakdown",
    "warehouse_queue",
    "fuel_log",
    "delivery_proof",
}
CATEGORY_ALIASES = {
    "closure": "closure",
    "road_closure": "closure",
    "accident": "obstruction",
    "jam": "congestion",
    "traffic": "congestion",
    "pothole": "obstruction",
    "parking": "parking",
    "parking_update": "parking",
    "warehouse": "warehouse",
    "queue": "warehouse",
}
SEVERITIES = {"low", "medium", "high", "critical"}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def enrich(event: dict) -> list[dict]:
    """Returns [enriched_event] or [] when the record is unusable."""
    if not isinstance(event, dict):
        return []

    event_type = str(event.get("event_type", "")).strip().lower()
    if event_type not in VALID_TYPES:
        return []

    # Coordinates are optional for trip_status, mandatory for reports.
    lat, lng = event.get("lat"), event.get("lng")
    if event_type in {"road_report", "parking_update", "breakdown", "warehouse_queue", "gps"}:
        if lat is None or lng is None:
            return []
    try:
        lat = float(lat) if lat is not None else None
        lng = float(lng) if lng is not None else None
    except (TypeError, ValueError):
        return []
    if lat is not None and not (-90 <= lat <= 90 and -180 <= lng <= 180):
        return []

    severity = str(event.get("severity", "medium")).strip().lower()
    if severity not in SEVERITIES:
        severity = "medium"

    category = event.get("category") or event_type
    category = CATEGORY_ALIASES.get(str(category).strip().lower(), str(category))

    out = dict(event)
    out.update(
        {
            "event_type": event_type,
            "event_id": str(event.get("event_id") or uuid.uuid4()),
            "ts": event.get("ts") or now_iso(),
            "enriched_at": now_iso(),
            "schema_version": SCHEMA_VERSION,
            "severity": severity,
            "category": category,
            "lat": lat,
            "lng": lng,
            "geocell": cell_id(lat, lng) if lat is not None else None,
            "validated": True,
        }
    )

    if event_type == "parking_update":
        spaces = event.get("available_spaces")
        if isinstance(spaces, (int, float)):
            out["status"] = "FULL" if spaces <= 0 else "OPEN"

    return [out]
