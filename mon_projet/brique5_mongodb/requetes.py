"""Brique 5 : requêtes MongoDB sur les résultats (aerien.vols_live et aerien.stats_vols).

  (a) les fenêtres de l'aéroport CDG (find) ;
  (b) le retard moyen par aéroport dans vols_live (pipeline $group puis $sort) ;
  (c) comparaison avec l'historique : globale, puis sur les mêmes heures que le direct.

Usage : docker exec labo python /travail/brique5_mongodb/requetes.py
"""
import argparse
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pymongo import MongoClient

from commun import config


def print_table(rows: list[dict[str, Any]], columns: list[str]) -> None:
    widths = {c: max([len(c)] + [len(str(r.get(c, ""))) for r in rows]) for c in columns}
    print(" | ".join(c.ljust(widths[c]) for c in columns))
    print("-+-".join("-" * widths[c] for c in columns))
    for row in rows:
        print(" | ".join(str(row.get(c, "")).ljust(widths[c]) for c in columns))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--uri", default=config.MONGO_URI)
    args = parser.parse_args()
    db = MongoClient(args.uri)[config.MONGO_DB]
    live, batch = db[config.LIVE_COLLECTION], db[config.BATCH_COLLECTION]

    print(f"{live.count_documents({})} fenetres dans {config.LIVE_COLLECTION}, "
          f"{batch.count_documents({})} documents dans {config.BATCH_COLLECTION}\n")

    print('(a) db.vols_live.find({"aeroport_depart": "CDG"}).sort("debut", 1)')
    cdg = list(live.find({"aeroport_depart": "CDG"}, {"_id": 0}).sort("debut", 1))
    for row in cdg:
        row["debut"] = row["debut"].strftime("%Y-%m-%d %H:%M")
        row["fin"] = row["fin"].strftime("%H:%M")
    print_table(cdg, ["debut", "fin", "aeroport_depart", "nb_vols", "retard_moy"])

    print("\n(b) retard moyen par aeroport dans vols_live : $group puis $sort")
    pipeline: list[dict[str, Any]] = [
        {"$group": {
            "_id": "$aeroport_depart",
            "nb_fenetres": {"$sum": 1},
            "nb_vols": {"$sum": "$nb_vols"},
            "retard_moy": {"$avg": "$retard_moy"},
            "somme_retards": {"$sum": {"$multiply": ["$retard_moy", "$nb_vols"]}},
        }},
        {"$project": {
            "_id": 0,
            "aeroport_depart": "$_id",
            "nb_fenetres": 1,
            "nb_vols": 1,
            "retard_moy": {"$round": ["$retard_moy", 2]},
            "retard_moy_pondere": {"$round": [{"$divide": ["$somme_retards", "$nb_vols"]}, 2]},
        }},
        {"$sort": {"retard_moy": -1}},
    ]
    by_airport = list(live.aggregate(pipeline))
    print_table(by_airport, ["aeroport_depart", "nb_fenetres", "nb_vols", "retard_moy", "retard_moy_pondere"])

    print("\n(c) direct compare a l'historique (stats_vols)")
    live_hours = sorted({d["debut"].hour for d in live.find({}, {"debut": 1})})
    history = {d["cle"]: d for d in batch.find({"type": "aeroport"})}
    comparison = []
    for row in by_airport:
        airport = row["aeroport_depart"]
        hourly = list(batch.find({"type": "aeroport_heure", "aeroport_depart": airport, "heure": {"$in": live_hours}}))
        same_hours_flights = sum(d["nb_vols"] for d in hourly)
        same_hours_delay = (
            round(sum(d["retard_moy"] * d["nb_vols"] for d in hourly) / same_hours_flights, 2)
            if same_hours_flights else None
        )
        comparison.append({
            "aeroport_depart": airport,
            "direct": row["retard_moy_pondere"],
            "historique_global": history[airport]["retard_moy"],
            "historique_memes_heures": same_hours_delay,
            "ecart_memes_heures": round(row["retard_moy_pondere"] - same_hours_delay, 2) if same_hours_delay else None,
        })
    print(f"heures UTC couvertes par le direct : {live_hours}")
    print_table(comparison, ["aeroport_depart", "direct", "historique_global", "historique_memes_heures", "ecart_memes_heures"])


if __name__ == "__main__":
    main()
