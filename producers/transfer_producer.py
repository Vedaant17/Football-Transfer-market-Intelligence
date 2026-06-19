import json
import time

from kafka import KafkaProducer

from configs.kafka_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_NAME
)

from producers.mock_transfer_generator import (
    generate_transfer
)


producer = KafkaProducer(
    bootstrap_servers=
        KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v:
        json.dumps(v).encode("utf-8")
)


def stream_transfers():

    while True:

        event = generate_transfer()

        producer.send(
            TOPIC_NAME,
            value=event
        )

        print(
            f"Sent: {event}"
        )

        time.sleep(2)


if __name__ == "__main__":

    stream_transfers()