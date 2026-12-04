import argparse
from pyspark.sql import SparkSession
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--entree", default="hdfs://hadoop:9000/usine/resultats/stats_machines")
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="usine")
args = parser.parse_args()

spark = SparkSession.builder.appName("vers_mongo").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
lignes = [r.asDict() for r in spark.read.parquet(args.entree).collect()]
spark.stop()

collection = MongoClient(args.uri)[args.base].stats_machines
collection.drop()
collection.insert_many(lignes)
print(collection.count_documents({}), "documents ecrits dans", args.base + ".stats_machines")
