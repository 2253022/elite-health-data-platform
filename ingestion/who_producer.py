import requests
import json
from kafka import KafkaProducer
import time

# -------------------------
# KAFKA PRODUCER
# -------------------------
producer = KafkaProducer(
    bootstrap_servers="localhost:9093",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "health-data"

# -------------------------
# WHO API (simple endpoint)
# -------------------------
BASE_URL = "https://ghoapi.azureedge.net/api/WHOSIS_000001"

countries = ["LSO", "ZAF", "BWA"]

print("🚀 Starting WHO producer...")

for country in countries:
    print(f"\n📡 Fetching data for {country}")

    url = f"{BASE_URL}"

    response = requests.get(url)
    data = response.json()["value"]

    count = 0

    for row in data:
        if row.get("SpatialDim") == country and row.get("TimeDim"):
            
            message = {
                "country": country,
                "year": int(row["TimeDim"]),
                "indicator": "WHOSIS_000001",
                "value": row.get("NumericValue")
            }

            producer.send(TOPIC, value=message)

            print("Sent:", message)

            count += 1
            time.sleep(0.05)

        if count > 20:
            break

producer.flush()
print("\n✅ DONE sending to Kafka")
