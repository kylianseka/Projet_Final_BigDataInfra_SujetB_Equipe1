"""Brique 4 : Spark Structured Streaming sur le topic vols_live, fenêtres fixes d'une minute.

Pour chaque aéroport de départ et chaque minute : nb_vols et retard_moy.
Les fenêtres sont écrites dans MongoDB (aerien.vols_live) par upsert sur (debut, aeroport_depart) :
en mode update, une même fenêtre est réémise à chaque micro-batch tant qu'elle n'est pas close,
l'upsert la met à jour au lieu de créer un doublon.
Les messages invalides sont comptés et journalisés, jamais perdus en silence.

À lancer AVANT le producteur. Usage :
  docker exec labo python /travail/brique4_streaming/streaming_vols.py [--duree 300]
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commun import config
from commun.qualite import validate_flights
from commun.schemas import LIVE_JSON_SCHEMA
from commun.spark_session import build_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", default=config.KAFKA_BROKER)
    parser.add_argument("--topic", default=config.KAFKA_TOPIC)
    parser.add_argument("--uri", default=config.MONGO_URI)
    parser.add_argument("--checkpoint", default=f"{config.CHECKPOINT_DIR}/vols_live_v1")
    parser.add_argument("--duree", type=int, default=0, help="arret apres N secondes (0 = sans fin)")
    args = parser.parse_args()

    collection = MongoClient(args.uri)[config.MONGO_DB][config.LIVE_COLLECTION]
    collection.create_index([("debut", ASCENDING), ("aeroport_depart", ASCENDING)], unique=True)

    spark = build_spark("brique4_streaming_vols", delta=config.LAKE_ACTIVE)
    kafka_records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.broker)
        .option("subscribe", args.topic)
        .option("startingOffsets", "latest")
        .load()
    )
    messages = kafka_records.select(
        F.from_json(F.col("value").cast("string"), LIVE_JSON_SCHEMA).alias("m")
    ).select("m.*")
    valid, rejected = validate_flights(messages, is_history=False)

    windows = (
        valid.withWatermark("horodatage", "2 minutes")
        .groupBy(F.window("horodatage", "1 minute"), "aeroport_depart")
        .agg(
            F.count("*").alias("nb_vols"),
            F.round(F.avg("retard_min"), 2).alias("retard_moy"),
        )
        .select(
            F.col("window.start").alias("debut"),
            F.col("window.end").alias("fin"),
            "aeroport_depart",
            "nb_vols",
            "retard_moy",
        )
    )

    def write_windows(batch: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        if not rows:
            return
        operations = [
            UpdateOne({"debut": r["debut"], "aeroport_depart": r["aeroport_depart"]}, {"$set": r}, upsert=True)
            for r in rows
        ]
        result = collection.bulk_write(operations)
        print(f"lot {batch_id} : {len(rows)} fenetre(s) recue(s), {result.upserted_count} creee(s), "
              f"{result.modified_count} mise(s) a jour", flush=True)

    def log_rejections(batch: DataFrame, batch_id: int) -> None:
        for row in batch.groupBy("motif_rejet").count().collect():
            print(f"lot {batch_id} : {row['count']} message(s) rejete(s), motif {row['motif_rejet']}", flush=True)

    windows_query = (
        windows.writeStream.outputMode("update")
        .foreachBatch(write_windows)
        .option("checkpointLocation", f"{args.checkpoint}/fenetres")
        .start()
    )
    rejections_query = (
        rejected.writeStream.foreachBatch(log_rejections)
        .option("checkpointLocation", f"{args.checkpoint}/rejets")
        .start()
    )
    queries = [windows_query, rejections_query]
    if config.LAKE_ACTIVE:
        # Couche Bronze du lac : message brut + métadonnées Kafka, append exactement une fois (checkpoint)
        bronze_path = config.lake_path("bronze", "vols_live")
        queries.append(
            kafka_records.select(
                F.col("value").cast("string").alias("valeur_json"),
                F.col("key").cast("string").alias("cle_kafka"),
                "partition",
                "offset",
                F.col("timestamp").alias("timestamp_kafka"),
                F.current_timestamp().alias("_date_ingestion"),
            )
            .writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{args.checkpoint}/bronze")
            .start(bronze_path)
        )
        print(f"lac actif : messages bruts ecrits dans {bronze_path}", flush=True)
    print(f"streaming demarre sur {args.topic}, ecriture dans {config.MONGO_DB}.{config.LIVE_COLLECTION}", flush=True)

    if args.duree > 0:
        windows_query.awaitTermination(args.duree)
        for query in queries:
            query.stop()
        print(f"arret apres {args.duree} s, {collection.count_documents({})} fenetres dans MongoDB", flush=True)
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
