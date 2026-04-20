from kafka import KafkaProducer
import json, csv, time

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

with open('ingestion/who_data.csv') as f:
    reader = csv.DictReader(f)
    for row in reader:
        producer.send('who_data', row)
        print("Sent:", row)
        time.sleep(1)

producer.flush()
