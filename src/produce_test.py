import json

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v:json.dumps(v).encode("utf-8"),
)

future = producer.send("bus-trip-updates", {"trip_id": "test-2", "arrival_delay": 120})
metadata = future.get(timeout=10)
print("Saved at offset:", metadata.offset)