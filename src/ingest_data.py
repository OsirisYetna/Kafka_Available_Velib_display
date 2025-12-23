import time
import requests
import json
from kafka import KafkaProducer
import os

API_KEY = os.getenv("API_VELIB_KEY")
URL =  f'https://api.jcdecaux.com/vls/v1/stations?apiKey={API_KEY}'

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
topic_name = "velib-stations"

while True:

    # Getting the information
    response = requests.get(URL)
    stations = response.json()

    # Send stations to Kafka
    for station in stations:
        producer.send(topic_name,station)
    print(f"Envoyé {len(stations)} stations dans le topic {topic_name}")
    time.sleep(10)
