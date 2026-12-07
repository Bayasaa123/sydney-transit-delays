import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from google.transit import gtfs_realtime_pb2

FEEDS = {
    "buses": "https://api.transport.nsw.gov.au/v1/gtfs/realtime/buses",
    "sydneytrains": "https://api.transport.nsw.gov.au/v2/gtfs/realtime/sydneytrains",
    "metro": "https://api.transport.nsw.gov.au/v2/gtfs/realtime/metro",
}

key = os.environ["TFNSW_API_KEY"]
headers = {"Authorization": "apikey " + key}

for mode, url in FEEDS.items():
    # 1. Folder per mode: landing/trip_updates/<mode>/
    out_dir = Path("landing/trip_updates") / mode
    out_dir.mkdir(parents=True, exist_ok=True)

    # 2. Call the API
    response = requests.get(url, headers=headers, timeout=30)
    response.raise_for_status()

    # 3. Decode protobuf
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)
    sydney_time = datetime.fromtimestamp(feed.header.timestamp, tz=ZoneInfo("Australia/Sydney"))

    # 4. Flatten: one row per stop
    rows = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        trip = entity.trip_update.trip
        for stu in entity.trip_update.stop_time_update:
            rows.append({
                "mode": mode,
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

    # 5. Save as JSON Lines
    file_name = out_dir / f"trip_updates_{feed.header.timestamp}.jsonl"
    with open(file_name, "w") as f:
        f.writelines(json.dumps(row) + "\n" for row in rows)

    print(f"{mode}: {len(rows)} rows at {sydney_time} -> {file_name}")