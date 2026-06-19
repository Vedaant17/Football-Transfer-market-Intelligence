import json
from kafka import KafkaProducer

from configs.kafka_config import (
    BOOTSTRAP_SERVERS,
    TOPIC_NAME
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

message = {
    "player": "Jude Bellingham",
    "from_club": "Real Madrid",
    "to_club": "Liverpool",
    "fee_million_eur": 120
}

future = producer.send(TOPIC_NAME, value=message)

metadata = future.get(timeout=10)

print(
    f"sent to topic={metadata.topic}, "
    f"partition={metadata.partition}, "
    f"offset={metadata.offset}"
)

producer.flush()