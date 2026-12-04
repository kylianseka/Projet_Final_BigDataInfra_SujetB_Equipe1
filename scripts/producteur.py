"""Publie en continu des messages JSON dans un topic Kafka, pour le sujet choisi.
Usage :
  python producteur.py --sujet A                 (topic commandes_live)
  python producteur.py --sujet B --debit 10      (topic vols_live)
  python producteur.py --sujet C --duree 300     (topic visionnages_live, s'arrete apres 300 secondes)
Le producteur ne s'arrete jamais tout seul si --duree n'est pas donne : arretez-le avec Ctrl+C."""
import argparse
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

import catalogues as c

TOPICS = {"A": "commandes_live", "B": "vols_live", "C": "visionnages_live"}
CLES = {"A": "categorie", "B": "aeroport_depart", "C": "genre"}

parser = argparse.ArgumentParser()
parser.add_argument("--sujet", required=True, choices=["A", "B", "C"])
parser.add_argument("--broker", default="kafka:9092")
parser.add_argument("--topic", default=None, help="par defaut : le topic du sujet")
parser.add_argument("--debit", type=float, default=10, help="messages par seconde")
parser.add_argument("--duree", type=int, default=0, help="duree en secondes (0 = sans fin)")
parser.add_argument("--graine", type=int, default=None)
args = parser.parse_args()
topic = args.topic or TOPICS[args.sujet]

rng = random.Random(args.graine)
abonnes = c.abonnes_c(random.Random(2028)) if args.sujet == "C" else None


def message(numero):
    maintenant = datetime.now(timezone.utc)
    horodatage = maintenant.strftime("%Y-%m-%dT%H:%M:%S")
    if args.sujet == "A":
        categorie, produit, prix, quantite = c.commande(rng, maintenant)
        return {"commande_id": "LIVE%07d" % numero, "produit": produit, "categorie": categorie,
                "quantite": quantite, "montant": round(prix * quantite, 2), "horodatage": horodatage}
    if args.sujet == "B":
        depart, arrivee, compagnie, retard = c.vol(rng, maintenant)
        return {"vol_id": "LV%06d" % numero, "compagnie": compagnie, "aeroport_depart": depart,
                "retard_min": retard, "horodatage": horodatage}
    uid, video, genre, appareil, duree = c.visionnage(rng, rng.choice(abonnes))
    return {"utilisateur_id": uid, "video_id": video, "genre": genre, "duree_min": duree, "horodatage": horodatage}


producteur = KafkaProducer(
    bootstrap_servers=args.broker,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
)
print("publication dans le topic", topic, "a", args.debit, "messages par seconde (Ctrl+C pour arreter)")
debut = time.time()
envoyes = 0
while args.duree == 0 or time.time() - debut < args.duree:
    envoyes += 1
    m = message(envoyes)
    producteur.send(topic, key=str(m[CLES[args.sujet]]), value=m)
    if envoyes % 50 == 0:
        print(envoyes, "messages envoyes, dernier :", m)
    time.sleep(1 / args.debit)
producteur.flush()
print("termine :", envoyes, "messages")
