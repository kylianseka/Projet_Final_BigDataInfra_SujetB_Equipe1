"""Verifie que les quatre briques de l'environnement repondent.
Usage : docker exec labo python /scripts/verifier_environnement.py"""
import sys


def test(nom, fonction):
    try:
        detail = fonction()
        print("OK     ", nom, "-", detail)
        return True
    except Exception as e:
        print("ECHEC  ", nom, "-", str(e).splitlines()[0][:150])
        return False


def kafka():
    from kafka import KafkaConsumer
    topics = sorted(KafkaConsumer(bootstrap_servers="kafka:9092").topics())
    return "topics existants : " + (", ".join(topics) if topics else "aucun pour l'instant")


def mongo():
    from pymongo import MongoClient
    c = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=4000)
    c.admin.command("ping")
    return "MongoDB repond, version " + c.server_info()["version"]


def spark_et_hdfs():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("verif").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    jvm = spark._jvm
    uri = jvm.java.net.URI("hdfs://hadoop:9000")
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, spark._jsc.hadoopConfiguration())
    racine = [str(f.getPath().getName()) for f in fs.listStatus(jvm.org.apache.hadoop.fs.Path("/"))]
    spark.stop()
    return "Spark demarre, HDFS repond, racine : " + (", ".join(racine) if racine else "vide")


def connecteur():
    import os
    import pyspark
    jars = os.listdir(os.path.join(os.path.dirname(pyspark.__file__), "jars"))
    if not any(j.startswith("spark-sql-kafka") for j in jars):
        raise RuntimeError("connecteur Kafka de Spark absent : docker compose build --no-cache labo")
    return "connecteur Kafka de Spark present"


def donnees():
    import glob
    fichiers = sorted(glob.glob("/donnees/*_historique.csv"))
    if not fichiers:
        raise RuntimeError("aucun fichier *_historique.csv dans /donnees")
    return "fichier historique present : " + ", ".join(f.split("/")[-1] for f in fichiers)


resultats = [test("Fichiers de donnees", donnees), test("Connecteur Kafka", connecteur), test("Kafka", kafka), test("MongoDB", mongo), test("Spark et HDFS", spark_et_hdfs)]
print()
print("Tout est pret." if all(resultats) else "Au moins un test a echoue : voir la section Depannage du LISEZMOI.")
sys.exit(0 if all(resultats) else 1)
