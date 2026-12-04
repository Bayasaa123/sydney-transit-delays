import os
import requests
from google.transit import gtfs_realtime_pb2
from datetime import datetime
from zoneinfo import ZoneInfo

key = os.environ["TFNSW_API_KEY"]
print("Key starts with:", key[:4])

URL = "https://api.transport.nsw.gov.au/v1/gtfs/realtime/buses"
headers = {"Authorization": "apikey " +key}

response = requests.get(URL, headers=headers, timeout=30)
print("Status:", response.status_code)
print("Bytes received:", len(response.content))

feed = gtfs_realtime_pb2.FeedMessage()
feed.ParseFromString(response.content)

print("Feed timestamp:", feed.header.timestamp)
print("Number of entities:", len(feed.entity))

sydney_time = datetime.fromtimestamp(feed.header.timestamp, tz=ZoneInfo("Australia/Sydney"))
print("Feed time (Sydney):", sydney_time)