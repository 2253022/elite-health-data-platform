import requests
import time
import json
from kafka import KafkaProducer

# -----------------------------
# Kafka Setup
# -----------------------------
producer = KafkaProducer(
    bootstrap_servers="localhost:9093",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "health-data"

# -----------------------------
# Countries of interest
# -----------------------------
countries = ["LSO", "ZAF", "BWA"]

# WHO API base (GHO API style endpoint)
BASE_URL = "https://ghoapi.azureedge.net/api/"

# Example indicator (you can change later)
INDICATOR = "WHOSIS_000001"  # Life expectancy

print("🚀 Starting WHO streaming pipeline...")

for country in countries:
    print(f"\n📡 Fetching data for {country}")

    url = f"{BASE_URL}{INDICATOR}"

    response = requests.get(url)

    if response.status_code != 200:
        print(f"❌ Failed for {country}")
        continue

    data = response.json().get("value", [])

    for record in data:
        if record.get("SpatialDim") != country:
            continue

        event = {
            "country": country,
            "year": record.get("TimeDim"),
            "indicator": INDICATOR,
            "value": record.get("NumericValue")
        }

        producer.send(TOPIC, value=event)
        print("Sent:", event)

        time.sleep(0.2)  # simulate streaming

producer.flush()
print("\n✅ WHO streaming completed")
