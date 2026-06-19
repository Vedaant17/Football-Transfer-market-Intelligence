import json
from kafka import KafkaConsumer

from configs.kafka_config import (
    BOOTSTRAP_SERVERS,
    TOPIC_NAME
)

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(
        m.decode("utf-8")
    )
)

print("Listening...")

for message in consumer:
    print(message.value)