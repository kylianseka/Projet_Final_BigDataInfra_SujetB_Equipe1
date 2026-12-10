"""Brique 6 (bonus) : prédire si un vol est retardé (retard >= 15 min) avec une régression logistique.

Variables : compagnie, aéroport de départ, heure (traitée en catégorie : son effet n'est pas linéaire).
Découpage 80 % apprentissage / 20 % test, évaluation par l'aire sous la courbe ROC.
Environ un vol sur quatre est retardé : un modèle qui répond toujours « à l'heure » a déjà ~75 %
d'accuracy sans rien apprendre, d'où l'AUC et la matrice de confusion.

Usage : docker exec labo python /travail/brique6_ml_bonus/modele_retards.py
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from commun import config
from commun.qualite import validate_flights
from commun.schemas import HISTORY_CSV_SCHEMA
from commun.spark_session import build_spark


# Probabilité de la classe « retardé » ; pyspark.ml.functions.vector_to_array exige pandas, absent de l'image.
delay_probability = F.udf(lambda vector: float(vector[1]), DoubleType())


def confusion(predictions: DataFrame, threshold: float) -> dict[str, int]:
    scored = predictions.withColumn("annonce", (delay_probability("probability") >= threshold).cast("int"))
    row = scored.agg(
        F.sum(((F.col("annonce") == 1) & (F.col("label") == 1)).cast("int")).alias("vp"),
        F.sum(((F.col("annonce") == 1) & (F.col("label") == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("annonce") == 0) & (F.col("label") == 1)).cast("int")).alias("fn"),
        F.sum(((F.col("annonce") == 0) & (F.col("label") == 0)).cast("int")).alias("vn"),
    ).first()
    return {k: int(row[k] or 0) for k in ("vp", "fp", "fn", "vn")}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--entree", default=config.LOCAL_COPY)
    parser.add_argument("--seuil", type=float, default=0.5)
    parser.add_argument("--graine", type=int, default=42)
    args = parser.parse_args()

    spark = build_spark("brique6_ml_vols")
    raw = spark.read.csv(args.entree, header=True, schema=HISTORY_CSV_SCHEMA)
    valid, _ = validate_flights(raw, is_history=True)
    data = valid.select(
        "compagnie",
        "aeroport_depart",
        F.hour("horodatage").cast("string").alias("heure"),
        F.col("est_retarde").cast("double").alias("label"),
    ).cache()

    total = data.count()
    delayed = data.filter("label = 1").count()
    print(f"vols : {total} | retardes : {delayed} ({100 * delayed / total:.1f} %)")
    print(f"accuracy du modele naif 'toujours a l'heure' : {100 * (total - delayed) / total:.1f} % "
          "(il ne detecte aucun retard)")

    train, test = data.randomSplit([0.8, 0.2], seed=args.graine)
    print(f"apprentissage : {train.count()} vols | test : {test.count()} vols")

    categorical = ["compagnie", "aeroport_depart", "heure"]
    stages = [
        StringIndexer(inputCols=categorical, outputCols=[f"{c}_idx" for c in categorical], handleInvalid="keep"),
        OneHotEncoder(inputCols=[f"{c}_idx" for c in categorical], outputCols=[f"{c}_vec" for c in categorical],
                      handleInvalid="keep"),
        VectorAssembler(inputCols=[f"{c}_vec" for c in categorical], outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=100),
    ]
    model = Pipeline(stages=stages).fit(train)
    predictions = model.transform(test)

    auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(predictions)
    test_total = test.count()
    test_delayed = test.filter("label = 1").count()
    c = confusion(predictions, args.seuil)
    accuracy = (c["vp"] + c["vn"]) / test_total
    precision = c["vp"] / (c["vp"] + c["fp"]) if c["vp"] + c["fp"] else 0.0
    recall = c["vp"] / (c["vp"] + c["fn"]) if c["vp"] + c["fn"] else 0.0

    print(f"\nAUC ROC sur le jeu de test : {auc:.3f} (0,5 = hasard)")
    print(f"seuil {args.seuil} : vrais positifs {c['vp']}, fausses alertes {c['fp']}, "
          f"retards manques {c['fn']}, vrais negatifs {c['vn']}")
    print(f"accuracy {accuracy:.3f} | precision {precision:.3f} | rappel {recall:.3f}")
    print(f"accuracy du modele naif sur ce jeu de test : {(test_total - test_delayed) / test_total:.3f}")

    # Seuil plus bas : on accepte plus de fausses alertes pour détecter davantage de retards.
    low = confusion(predictions, 0.3)
    low_recall = low["vp"] / (low["vp"] + low["fn"]) if low["vp"] + low["fn"] else 0.0
    print(f"seuil 0.3 : rappel {low_recall:.3f}, fausses alertes {low['fp']}")
    spark.stop()


if __name__ == "__main__":
    main()
