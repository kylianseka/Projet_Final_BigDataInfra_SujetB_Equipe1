import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--entree", default="hdfs://hadoop:9000/usine/brut/mesures_historique.csv")
parser.add_argument("--sortie", default="hdfs://hadoop:9000/usine/resultats/stats_machines")
parser.add_argument("--seuil", type=float, default=90)
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("batch_usine")
    .config("spark.hadoop.dfs.replication", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

mesures = spark.read.csv(args.entree, header=True, inferSchema=True)
propres = mesures.dropna(subset=["temperature"])
print("mesures lues :", mesures.count())
print("mesures sans temperature ecartees :", mesures.count() - propres.count())

stats = (
    propres.groupBy("machine", "atelier")
    .agg(
        F.count("*").alias("nb_mesures"),
        F.round(F.avg("temperature"), 2).alias("temp_moyenne"),
        F.max("temperature").alias("temp_max"),
        F.sum(F.when(F.col("temperature") > args.seuil, 1).otherwise(0)).alias("nb_surchauffes"),
    )
    .orderBy("machine")
)
stats.show()
stats.write.mode("overwrite").parquet(args.sortie)

print("surchauffes par atelier :")
(
    propres.filter(F.col("temperature") > args.seuil)
    .groupBy("atelier")
    .count()
    .orderBy("atelier")
    .show()
)
spark.stop()
