"""Brique 2 : analyse de l'historique des vols avec Spark, résultats dans MongoDB (stats_vols).

Lit la copie locale récupérée depuis HDFS (Brique 1), valide chaque ligne, puis calcule :
  (a) le nombre de vols et le retard moyen par aéroport de départ ;
  (b) le taux de vols retardés (en %) par compagnie ;
  (c) les 5 liaisons les plus fréquentes.
Calcule aussi le retard moyen par aéroport et par heure, pour comparer le direct à l'historique
de la même tranche horaire (Brique 5).

Rejouable : écriture par upsert sur (type, cle), aucun doublon en cas de relance.
Usage : docker exec labo python /travail/brique2_batch/analyse_vols.py
"""
import argparse
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commun import config
from commun.qualite import validate_flights
from commun.schemas import HISTORY_CSV_SCHEMA
from commun.spark_session import build_spark


def delay_indicators(flights: DataFrame, *keys: str) -> DataFrame:
    return flights.groupBy(*keys).agg(
        F.count("*").alias("nb_vols"),
        F.round(F.avg("retard_min"), 2).alias("retard_moy"),
        F.round(100 * F.avg(F.col("est_retarde").cast("int")), 2).alias("taux_retard_pct"),
    )


def to_documents(frame: DataFrame, doc_type: str, key: Any) -> list[dict[str, Any]]:
    documents = []
    for row in frame.collect():
        values = row.asDict()
        documents.append({"type": doc_type, "cle": key(values), **values})
    return documents


def upsert(collection: Any, documents: list[dict[str, Any]]) -> int:
    operations = [
        UpdateOne({"type": d["type"], "cle": d["cle"]}, {"$set": d}, upsert=True) for d in documents
    ]
    result = collection.bulk_write(operations)
    return result.upserted_count + result.modified_count


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--entree", default=config.LOCAL_COPY)
    parser.add_argument("--uri", default=config.MONGO_URI)
    args = parser.parse_args()

    spark = build_spark("brique2_batch_vols")
    raw = spark.read.csv(args.entree, header=True, schema=HISTORY_CSV_SCHEMA, mode="PERMISSIVE")
    valid, rejected = validate_flights(raw, is_history=True)
    valid = valid.cache()

    nb_read, nb_valid = raw.count(), valid.count()
    print(f"lignes lues : {nb_read} | valides : {nb_valid} | rejetees : {nb_read - nb_valid}")
    if nb_read != nb_valid:
        rejected.groupBy("motif_rejet").count().show(truncate=False)

    by_airport = delay_indicators(valid, "aeroport_depart").orderBy(F.desc("retard_moy"))
    by_airline = delay_indicators(valid, "compagnie").orderBy(F.desc("taux_retard_pct"))
    top_routes = (
        valid.groupBy("aeroport_depart", "aeroport_arrivee")
        .agg(F.count("*").alias("nb_vols"))
        .orderBy(F.desc("nb_vols"), "aeroport_depart", "aeroport_arrivee")
        .limit(5)
    )
    by_airport_hour = delay_indicators(
        valid.withColumn("heure", F.hour("horodatage")), "aeroport_depart", "heure"
    )

    print("\n(a) nombre de vols et retard moyen par aeroport de depart")
    by_airport.show()
    print("(b) taux de vols retardes (%) par compagnie")
    by_airline.show()
    print("(c) les 5 liaisons les plus frequentes")
    top_routes.show()

    route_docs = to_documents(top_routes, "liaison", lambda v: f"{v['aeroport_depart']}-{v['aeroport_arrivee']}")
    for rank, document in enumerate(route_docs, start=1):
        document["rang"] = rank
    documents = (
        to_documents(by_airport, "aeroport", lambda v: v["aeroport_depart"])
        + to_documents(by_airline, "compagnie", lambda v: v["compagnie"])
        + route_docs
        + to_documents(by_airport_hour, "aeroport_heure", lambda v: f"{v['aeroport_depart']}|{v['heure']:02d}")
    )
    spark.stop()

    collection = MongoClient(args.uri)[config.MONGO_DB][config.BATCH_COLLECTION]
    collection.create_index([("type", ASCENDING), ("cle", ASCENDING)], unique=True)
    # Le top 5 peut changer d'une exécution à l'autre : on retire les liaisons sorties du classement.
    collection.delete_many({"type": "liaison", "cle": {"$nin": [d["cle"] for d in route_docs]}})
    changed = upsert(collection, documents)
    total = collection.count_documents({})
    print(f"MongoDB {config.MONGO_DB}.{config.BATCH_COLLECTION} : {len(documents)} documents calcules, "
          f"{changed} inseres ou modifies, {total} au total")


if __name__ == "__main__":
    main()
