from kafka import KafkaConsumer
import psycopg2
import json
import uuid

# ---------- PostgreSQL ----------
conn = psycopg2.connect(
    host="localhost",
    port=5432,
    database="gps_pipeline",
    user="postgres",
    password="18616898225Bstew!"
)

cursor = conn.cursor()

insert_sql = """
INSERT INTO gps_events (
    event_id,
    bus_id,
    latitude,
    longitude,
    speed,
    heading,
    event_time,
    source,
    raw_metadata
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING;
"""

# ---------- Kafka ----------
consumer = KafkaConsumer(
    "bus-gps-normalized",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print("Kafka → PostgreSQL consumer started...")

for msg in consumer:
    event = msg.value
    print(event)

    event_id = str(uuid.uuid4())

    cursor.execute(
        insert_sql,
        (
            event_id,
            event["bus_id"],
            event["latitude"],
            event["longitude"],
            event.get("speed_mps"),
            event.get("heading_deg"),
            event["event_timestamp"],
            event.get("source"),
            json.dumps({
                "route": event.get("route"),
                "ingested_at": event.get("ingested_at")
            })
        )
    )

    conn.commit()
