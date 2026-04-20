from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "health-data",
    bootstrap_servers="localhost:9093",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("📥 Listening to Kafka topic: health-data...\n")

for message in consumer:
    print("Received:", message.value)
