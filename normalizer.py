from datetime import datetime, timezone

def normalize_event(raw, bus_id):
    try:
        lat = float(raw["lat"])
        lon = float(raw["lon"])

        if not (-90 <= lat <= 90):
            raise ValueError("Invalid latitude")
        if not (-180 <= lon <= 180):
            raise ValueError("Invalid longitude")

        event_ts = datetime.fromtimestamp(
            raw["ts"], tz=timezone.utc
        ).isoformat()

        normalized = {
            "bus_id": bus_id,
            "route": raw.get("route"),
            "event_timestamp": event_ts,
            "latitude": lat,
            "longitude": lon,
            "speed_mps": raw.get("speed"),
            "heading_deg": raw.get("heading"),
            "source": "gps_simulator_v1",
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        }

        return normalized

    except Exception as e:
        print(f"❌ Normalization failed for {bus_id}: {e}")
        return None
