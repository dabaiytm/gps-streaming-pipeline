from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "bus-gps-normalized",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)

print("🔍 Listening to normalized events...\n")

for msg in consumer:
    print(f"KEY={msg.key}")
    print(json.dumps(msg.value, indent=2))
    print("-" * 50)
