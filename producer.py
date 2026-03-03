import csv
import time
from kafka import KafkaProducer
import json

KAFKA_BROKER = "localhost:9092"
TOPIC = "weather.raw"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

csv_file = r"D:\projects\big_data_project\UrbanAirPollutionDataset_fixed.csv"

def read_csv_rows(file_path):
    with open(file_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield row

batch_size = 500
batch = []

for record in read_csv_rows(csv_file):

    batch.append(record)

    if len(batch) == batch_size:

        print(json.dumps(batch, indent=2))

        producer.send(TOPIC, batch)

        producer.flush()
        batch = []

        time.sleep(10)

if batch:
    print(json.dumps(batch, indent=2))
    producer.send(TOPIC, batch)
    producer.flush()
