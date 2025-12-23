import json
from kafka import KafkaConsumer, KafkaProducer

# Consumer qui lit le topic velib-stations
consumer = KafkaConsumer(
    "velib-stations",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset="earliest"
)

# Producer pour envoyer les changements
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

last_status = {}  # {station_id: station_data}

def detect_changes(station):
    station_id = station["number"]
    changes = {}

    if station_id not in last_status:
        changes["new_station"] = True
        return True, changes

    prev = last_status[station_id]

    for field in ["available_bike_stands", "available_bikes", "bike_stands"]:
        if prev[field] != station[field]:
            changes[field] = (prev[field], station[field])

    if len(changes) > 0:
        return True, changes

    return False, {}

# Boucle principale
for msg in consumer:
    station = msg.value  # une station à la fois

    has_changed, changes = detect_changes(station)

    if has_changed:
        event = {
            "station": station,
            "changes": changes
        }
        print(f"Changement détecté : {changes}")
        producer.send("stations-status", event)

    # Mise à jour
    last_status[station["number"]] = station

