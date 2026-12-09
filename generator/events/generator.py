import json
import random
import time

from confluent_kafka import KafkaException, Producer

import config
from dirty import to_messages
from session import Catalog, session

def connect():
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    while True:
        try:
            topics = producer.list_topics(timeout=5).topics
            break
        except KafkaException as e:
            print(f"Kafka indisponibil momentan ({e}), se reincearca...")
            time.sleep(2)

    if config.KAFKA_TOPIC not in topics:
        raise SystemExit(f"Topicul '{config.KAFKA_TOPIC}' nu exista.")
    print(f"Conectat la {config.KAFKA_BOOTSTRAP}, topic '{config.KAFKA_TOPIC}'.")
    return producer


def main():
    random.seed(config.RANDOM_SEED)
    catalog = Catalog(config.CATALOG_PATH)
    rates = json.loads(config.RATES_PATH.read_text())
    producer = connect()

    sessions = []
    # cand chemam session(catalog, rates) primim inapoi un obiect generator
    for _ in range(config.ACTIVE_USERS):
        sessions.append(session(catalog, rates))
    while True:
        # alegem un user activ si ii luam urmatorul eveniment
        i = random.randrange(len(sessions))
        event = next(sessions[i], None)
        if event is None:
            # inlocuim sesiunea userului cu alta
            sessions[i] = session(catalog, rates)
            continue

        # cheia = sesiunea, ca evenimentele ei sa ramana in ordine in aceeasi partitie
        for message in to_messages(event, config.DIRTY_RATE):
            producer.produce(config.KAFKA_TOPIC, message, key=event["user_session"])
        producer.poll(0)
        time.sleep(1 / config.EVENTS_PER_SECOND)


if __name__ == "__main__":
    main()
