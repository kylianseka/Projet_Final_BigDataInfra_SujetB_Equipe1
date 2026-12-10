"""Couche Silver : vols validés et unifiés (historique + direct), rejets tracés avec leur motif.

Lit Bronze en entier, applique commun.qualite, puis fusionne dans silver/vols par MERGE sur
(source, vol_id, horodatage) : le producteur renumérote vol_id à chaque lancement, l'horodatage
est donc nécessaire pour identifier un vol du direct. Relancer le job ne crée aucun doublon.
Usage : docker exec labo python /travail/medaillon/silver_vols.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commun import config
from commun.qualite import validate_flights
from commun.schemas import LIVE_JSON_SCHEMA
from commun.spark_session import build_spark

MERGE_KEY = ["source", "vol_id", "horodatage"]


def history_flights(spark: SparkSession) -> tuple[DataFrame, DataFrame, int]:
    bronze = spark.read.format("delta").load(config.lake_path("bronze", "vols_historique"))
    valid, rejected = validate_flights(bronze, is_history=True)
    return valid.withColumn("source", F.lit("historique")), rejected.withColumn("source", F.lit("historique")), bronze.count()


def live_flights(spark: SparkSession) -> tuple[DataFrame, DataFrame, int]:
    path = config.lake_path("bronze", "vols_live")
    if not DeltaTable.isDeltaTable(spark, path):
        print("bronze vols_live absent : aucun vol du direct a traiter")
        empty = spark.createDataFrame([], "vol_id string")
        return empty, empty, 0
    bronze = spark.read.format("delta").load(path)
    parsed = bronze.select(F.from_json("valeur_json", LIVE_JSON_SCHEMA).alias("m"), "valeur_json").select("m.*", "valeur_json")
    valid, rejected = validate_flights(parsed, is_history=False)
    valid = valid.withColumn("aeroport_arrivee", F.lit(None).cast("string")).withColumn("source", F.lit("live"))
    return valid, rejected.withColumn("source", F.lit("live")), bronze.count()


def main() -> None:
    spark = build_spark("silver_vols", delta=True)
    columns = ["source", "vol_id", "horodatage", "compagnie", "aeroport_depart", "aeroport_arrivee", "retard_min", "est_retarde"]

    hist_valid, hist_rejected, hist_read = history_flights(spark)
    live_valid, live_rejected, live_read = live_flights(spark)

    valid = hist_valid.select(*columns)
    if live_read:
        valid = valid.unionByName(live_valid.select(*columns))
    valid = (
        valid.dropDuplicates(MERGE_KEY)
        .withColumn("heure", F.hour("horodatage"))
        .withColumn("date", F.to_date("horodatage"))
        .withColumn("_date_maj", F.current_timestamp())
        .cache()
    )
    nb_valid = valid.count()

    target_path = config.lake_path("silver", "vols")
    if DeltaTable.isDeltaTable(spark, target_path):
        before = spark.read.format("delta").load(target_path).count()
        condition = " AND ".join(f"cible.{k} = maj.{k}" for k in MERGE_KEY)
        (
            DeltaTable.forPath(spark, target_path).alias("cible")
            .merge(valid.alias("maj"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        before = 0
        valid.write.format("delta").save(target_path)
    after = spark.read.format("delta").load(target_path).count()

    rejected_columns = ["source", "motif_rejet", "vol_id", "horodatage", "aeroport_depart", "compagnie", "retard_min"]
    rejected = hist_rejected.select(*[F.col(c).cast("string") for c in rejected_columns])
    if live_read:
        rejected = rejected.unionByName(live_rejected.select(*[F.col(c).cast("string") for c in rejected_columns]))
    rejected.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.lake_path("silver", "rejets"))
    nb_rejected = spark.read.format("delta").load(config.lake_path("silver", "rejets")).count()

    print(f"bronze lu : historique {hist_read}, direct {live_read}")
    print(f"silver : {nb_valid} vols valides apres dedoublonnage, {nb_rejected} rejet(s) dans silver/rejets")
    print(f"silver/vols : {before} lignes avant MERGE, {after} apres ({after - before} nouvelles)")
    spark.read.format("delta").load(target_path).groupBy("source").count().orderBy("source").show()
    spark.stop()


if __name__ == "__main__":
    main()
