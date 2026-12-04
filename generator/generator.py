import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer

import config

random.seed(config.RANDOM_SEED)
producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})

while True:
    try:
        topics = producer.list_topics(timeout=5).topics
        break
    except KafkaException as e:
        print(f"Kafka indisponibil ({e}), reincerc...")
        time.sleep(2)

if config.KAFKA_TOPIC not in topics:
    raise SystemExit(f"Topicul '{config.KAFKA_TOPIC}' nu exista.")
print(f"Conectat la {config.KAFKA_BOOTSTRAP}, topic '{config.KAFKA_TOPIC}'.")

# todo: inlocuit cu sesiuni bazate pe catalog
while True:
    event = {
        "event_time": datetime.now(timezone.utc).isoformat(),
        "event_type": random.choice(["view", "cart", "remove_from_cart", "purchase"]),
        "product_id": random.randint(1000, 9999),
        "price": round(random.uniform(1, 1000), 2),
        "user_id": random.randint(1, config.ACTIVE_USERS),
    }
    producer.produce(config.KAFKA_TOPIC, json.dumps(event))
    producer.poll(0)
    time.sleep(1 / config.EVENTS_PER_SECOND)
