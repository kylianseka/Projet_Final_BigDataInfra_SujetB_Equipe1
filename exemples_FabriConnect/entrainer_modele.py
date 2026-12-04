import argparse
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

parser = argparse.ArgumentParser()
parser.add_argument("--entree", default="/donnees/maintenance_historique.csv")
parser.add_argument("--modele", default="hdfs://hadoop:9000/usine/modeles/modele_panne")
parser.add_argument("--seuil", type=float, default=0.5, help="probabilite a partir de laquelle on annonce une panne")
parser.add_argument("--arbres", type=int, default=50)
args = parser.parse_args()

spark = SparkSession.builder.appName("entrainement_usine").config("spark.hadoop.dfs.replication", "1").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

donnees = spark.read.csv(args.entree, header=True, inferSchema=True).withColumnRenamed("panne_proche", "label")
donnees = donnees.dropna(subset=["temp_moyenne", "temp_max", "vibration_moyenne", "label"])
total = donnees.count()
pannes = donnees.filter("label = 1").count()
print("fenetres lues :", total)
print("fenetres avant une panne :", pannes, "(" + str(round(100 * pannes / total, 1)) + " %)")
print("precision d'un modele qui annonce toujours 'pas de panne' :", str(round(100 * (total - pannes) / total, 1)) + " %")

apprentissage, test = donnees.randomSplit([0.8, 0.2], seed=42)
print("apprentissage :", apprentissage.count(), "fenetres, test :", test.count(), "fenetres")

etapes = [
    StringIndexer(inputCol="machine", outputCol="machine_num", handleInvalid="keep"),
    OneHotEncoder(inputCols=["machine_num"], outputCols=["machine_vec"], handleInvalid="keep"),
    VectorAssembler(inputCols=["temp_moyenne", "temp_max", "vibration_moyenne", "machine_vec"], outputCol="features"),
]
candidats = {
    "regression logistique": LogisticRegression(featuresCol="features", labelCol="label", maxIter=50),
    "foret aleatoire": RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=args.arbres, seed=42),
}
evaluateur = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")


proba_panne = F.udf(lambda v: float(v[1]), DoubleType())


def resume(predictions):
    p = predictions.withColumn("proba", proba_panne("probability")).withColumn("annonce", (F.col("proba") >= args.seuil).cast("int"))
    c = p.agg(
        F.sum(F.when((F.col("annonce") == 1) & (F.col("label") == 1), 1).otherwise(0)).alias("vp"),
        F.sum(F.when((F.col("annonce") == 1) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("annonce") == 0) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
        F.sum(F.when((F.col("annonce") == 0) & (F.col("label") == 0), 1).otherwise(0)).alias("vn"),
    ).first()
    vp, fp, fn, vn = c["vp"], c["fp"], c["fn"], c["vn"]
    precision = vp / (vp + fp) if vp + fp else 0.0
    rappel = vp / (vp + fn) if vp + fn else 0.0
    exactitude = (vp + vn) / (vp + fp + fn + vn)
    return vp, fp, fn, vn, precision, rappel, exactitude


meilleur = None
modeles = {}
for nom, algo in candidats.items():
    modele = Pipeline(stages=etapes + [algo]).fit(apprentissage)
    modeles[nom] = modele
    predictions = modele.transform(test)
    auc = evaluateur.evaluate(predictions)
    vp, fp, fn, vn, precision, rappel, exactitude = resume(predictions)
    print("\n== " + nom + " ==")
    print("AUC :", round(auc, 3))
    print("seuil", args.seuil, ": vrais positifs", vp, ", fausses alertes", fp, ", pannes manquees", fn, ", vrais negatifs", vn)
    print("precision :", round(precision, 3), ", rappel :", round(rappel, 3), ", exactitude :", round(exactitude, 3))
    if meilleur is None or auc > meilleur[0]:
        meilleur = (auc, nom, modele)

auc, nom, modele = meilleur
print("\nmodele retenu :", nom, "(AUC " + str(round(auc, 3)) + ")")
importances = modeles["foret aleatoire"].stages[-1].featureImportances.toArray()
print("importance des variables (foret) : temp_moyenne", round(importances[0], 3), ", temp_max", round(importances[1], 3),
      ", vibration_moyenne", round(importances[2], 3), ", machine", round(float(importances[3:].sum()), 3))
modele.write().overwrite().save(args.modele)
print("modele enregistre dans", args.modele)
spark.stop()
