"""Couche Bronze : l'historique tel qu'il est arrivé, en texte, avec sa provenance.

Aucune transformation métier : si une règle Silver change, on rejoue depuis Bronze.
Rejouable : écrasement complet de la table (le fichier source est figé).
Usage : docker exec labo python /travail/medaillon/bronze_historique.py
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from commun import config
from commun.schemas import HISTORY_CSV_SCHEMA
from commun.spark_session import build_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--entree", default=config.LOCAL_COPY)
    parser.add_argument("--sortie", default=config.lake_path("bronze", "vols_historique"))
    args = parser.parse_args()

    spark = build_spark("bronze_historique", delta=True)
    raw = (
        spark.read.csv(args.entree, header=True, schema=HISTORY_CSV_SCHEMA)
        .withColumn("_fichier_source", F.lit(f"hdfs://hadoop:9000{config.HDFS_DIR}/{config.HISTORY_FILE}"))
        .withColumn("_date_ingestion", F.current_timestamp())
    )
    raw.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(args.sortie)

    written = spark.read.format("delta").load(args.sortie).count()
    print(f"bronze vols_historique : {written} lignes ecrites dans {args.sortie}")
    spark.stop()


if __name__ == "__main__":
    main()
