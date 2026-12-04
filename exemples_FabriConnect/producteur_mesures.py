import argparse
import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

MACHINES = [
    ("M01", "A"), ("M02", "A"), ("M03", "A"),
    ("M04", "B"), ("M05", "B"), ("M06", "B"),
    ("M07", "C"), ("M08", "C"),
]
TEMP_BASE = {"M01": 65, "M02": 68, "M03": 66, "M04": 70, "M05": 78, "M06": 67, "M07": 64, "M08": 69}

parser = argparse.ArgumentParser()
parser.add_argument("--broker", default="kafka:9092")
parser.add_argument("--topic", default="mesures_usine")
parser.add_argument("--debit", type=float, default=5)
parser.add_argument("--duree", type=int, default=0)
parser.add_argument("--surchauffe", type=float, default=0.04)
args = parser.parse_args()

producteur = KafkaProducer(
    bootstrap_servers=args.broker,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
)

debut = time.time()
envoyes = 0
while args.duree == 0 or time.time() - debut < args.duree:
    machine, atelier = random.choice(MACHINES)
    temperature = random.gauss(TEMP_BASE[machine], 4)
    if random.random() < args.surchauffe:
        temperature += random.uniform(25, 35)
    message = {
        "horodatage": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
        "machine": machine,
        "atelier": atelier,
        "temperature": round(temperature, 1),
        "vibration": round(max(0.2, random.gauss(3.0, 0.6)), 2),
    }
    producteur.send(args.topic, key=machine, value=message)
    envoyes += 1
    if envoyes % 20 == 0:
        print(envoyes, "messages envoyes, dernier :", message)
    time.sleep(1 / args.debit)

producteur.flush()
print("termine :", envoyes, "messages")
