"""Couche Gold : modèle en étoile et agrégats prêts pour Power BI, recalculés en entier depuis Silver.

Tables : fait_vols, fait_fenetres_live, dim_aeroport, dim_compagnie, dim_date, dim_heure,
agg_aeroport, agg_compagnie, agg_liaisons_top5, agg_heure.
Le recalcul complet (quelques secondes) est plus simple et plus sûr qu'une mise à jour incrémentale.
Usage : docker exec labo python /travail/medaillon/gold_modele.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commun import config
from commun.spark_session import build_spark

AIRPORT_FILE = str(Path(__file__).resolve().parent / "dim_aeroport.csv")


def save(frame: DataFrame, table: str) -> None:
    path = config.lake_path("gold", table)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    print(f"gold/{table} : {frame.count()} lignes")


def indicators(frame: DataFrame, *keys: str) -> DataFrame:
    return frame.groupBy(*keys).agg(
        F.count("*").alias("nb_vols"),
        F.round(F.avg("retard_min"), 2).alias("retard_moy"),
        F.round(100 * F.avg(F.col("est_retarde").cast("int")), 2).alias("taux_retard_pct"),
    )


def main() -> None:
    spark = build_spark("gold_modele", delta=True)
    silver = spark.read.format("delta").load(config.lake_path("silver", "vols")).cache()
    history = silver.filter(F.col("source") == "historique")
    live = silver.filter(F.col("source") == "live")

    save(
        silver.select(
            "source", "vol_id", "horodatage", "date", "heure", "compagnie", "aeroport_depart",
            "aeroport_arrivee", "retard_min", "est_retarde",
            F.when(F.col("aeroport_arrivee").isNotNull(), F.concat_ws("-", "aeroport_depart", "aeroport_arrivee")).alias("liaison"),
        ),
        "fait_vols",
    )
    save(
        live.groupBy(F.window("horodatage", "1 minute"), "aeroport_depart")
        .agg(
            F.count("*").alias("nb_vols"),
            F.round(F.avg("retard_min"), 2).alias("retard_moy"),
            F.sum(F.col("est_retarde").cast("int")).alias("nb_retardes"),
        )
        .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "aeroport_depart",
                "nb_vols", "retard_moy", "nb_retardes", F.hour("window.start").alias("heure")),
        "fait_fenetres_live",
    )

    save(spark.read.csv(AIRPORT_FILE, header=True, schema="code string, ville string, latitude double, longitude double"),
         "dim_aeroport")
    save(spark.createDataFrame([(a,) for a in config.AIRLINES], "compagnie string"), "dim_compagnie")
    save(
        silver.select("date").distinct().select(
            "date",
            F.date_format("date", "EEEE").alias("jour_semaine"),
            F.weekofyear("date").alias("semaine"),
            F.month("date").alias("mois"),
        ),
        "dim_date",
    )
    save(
        spark.range(24).select(
            F.col("id").cast("int").alias("heure"),
            F.when(F.col("id") < 12, "matin").when(F.col("id") < 17, "apres-midi").otherwise("soir").alias("tranche"),
        ),
        "dim_heure",
    )

    save(indicators(history, "aeroport_depart"), "agg_aeroport")
    save(indicators(history, "compagnie"), "agg_compagnie")
    save(indicators(history, "heure"), "agg_heure")
    save(
        history.groupBy("aeroport_depart", "aeroport_arrivee").agg(F.count("*").alias("nb_vols"))
        .orderBy(F.desc("nb_vols"), "aeroport_depart", "aeroport_arrivee").limit(5),
        "agg_liaisons_top5",
    )
    spark.stop()


if __name__ == "__main__":
    main()
