from kafka import KafkaConsumer
import json
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'weather.transformed'
CONSUMER_GROUP = 'weather_analyzer_group'

def run_consumer():
    consumer = None
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True
        )

        logging.info(f"Consumer started successfully. Listening to topic: {KAFKA_TOPIC}")
        logging.info("---" * 15)

        for message in consumer:
            topic = message.topic
            partition = message.partition
            offset = message.offset
            value = message.value

            print(f"[Topic: {topic}, Partition: {partition}, Offset: {offset}]")
            print(json.dumps(value, indent=4, ensure_ascii=False))
            print("-" * 30)

    except Exception as e:
        logging.error(f"Error in consumer: {e}")
    finally:
        if consumer:
            consumer.close()
            logging.info("Kafka consumer closed.")

if __name__ == "__main__":
    run_consumer()
