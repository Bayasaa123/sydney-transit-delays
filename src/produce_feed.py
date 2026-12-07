import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from google.transit import gtfs_realtime_pb2
from kafka import KafkaProducer

URL = "https://api.transport.nsw.gov.au/v1/gtfs/realtime/buses"

# 1. Read the API key
key = os.environ["TFNSW_API_KEY"]
headers = {"Authorization": "apikey " + key}

# 2. Call the API
response = requests.get(URL, headers=headers, timeout=30)
response.raise_for_status()
print("Status:", response.status_code)

# 3. Decode protobuf
feed = gtfs_realtime_pb2.FeedMessage()
feed.ParseFromString(response.content)
sydney_time = datetime.fromtimestamp(feed.header.timestamp, tz=ZoneInfo("Australia/Sydney"))
print("Feed time (Sydney):", sydney_time)

# 4. Flatten: one row per stop
rows = []
for entity in feed.entity:
    trip = entity.trip_update.trip
    for stu in entity.trip_update.stop_time_update:
        rows.append({
            "feed_ts": feed.header.timestamp,
            "trip_id": trip.trip_id,
            "route_id": trip.route_id,
            "start_date": trip.start_date,
            "stop_sequence": stu.stop_sequence,
            "stop_id": stu.stop_id,
            "arrival_delay": stu.arrival.delay,
            "arrival_time": stu.arrival.time,
            "stop_status": stu.schedule_relationship,
        })

# # 5. Save as JSON Lines
# out_dir = Path("landing/buses")
# out_dir.mkdir(parents=True, exist_ok=True)
# file_name = out_dir / f"trip_updates_{feed.header.timestamp}.jsonl"
# with open(file_name, "w") as f:
#     f.writelines(json.dumps(row) + "\n" for row in rows)

# print("Saved", len(rows), "rows to", file_name)

# 5. Send each row to Kafka
TOPIC = "bus-trip-updates"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

for row in rows:
    producer.send(TOPIC, key=row["trip_id"], value=row)

producer.flush()
print("Sent", len(rows), "events to", TOPIC)