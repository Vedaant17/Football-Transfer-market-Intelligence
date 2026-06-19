import json
import random
import time

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

players = [
    "Jude Bellingham",
    "Kylian Mbappe",
    "Erling Haaland",
    "Bukayo Saka",
    "Pedri",
    "Florian Wirtz",
    "Lamine Yamal",
    "Rodrygo",
    "Declan Rice",
    "Cole Palmer"
]

clubs = [
    "Liverpool",
    "Arsenal",
    "Barcelona",
    "Real Madrid",
    "Manchester City",
    "Chelsea",
    "PSG",
    "Bayern Munich"
]

while True:
    transfer = {
        "player": random.choice(players),
        "from_club": random.choice(clubs),
        "to_club": random.choice(clubs),
        "fee_million_eur": random.randint(20, 200)
    }

    producer.send(
        "football-transfers",
        value=transfer
    )

    producer.flush()

    print(transfer)

    time.sleep(2)