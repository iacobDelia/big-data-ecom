import uuid

from confluent_kafka import Consumer

import config

N = 10

consumer = Consumer({
    "bootstrap.servers": config.KAFKA_BOOTSTRAP,
    "group.id": f"test-{uuid.uuid4()}",
    "auto.offset.reset": "latest",
})
consumer.subscribe([config.KAFKA_TOPIC])

count = 0
while count < N:
    msg = consumer.poll(5)
    if msg is None or msg.error():
        continue
    print(msg.value().decode())
    count += 1

consumer.close()
