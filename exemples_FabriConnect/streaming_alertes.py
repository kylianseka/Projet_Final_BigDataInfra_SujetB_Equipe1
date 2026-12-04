import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--broker", default="kafka:9092")
parser.add_argument("--topic", default="mesures_usine")
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="usine")
parser.add_argument("--seuil", type=float, default=90)
parser.add_argument("--checkpoint", default="/tmp/checkpoint_usine")
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("streaming_usine")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("horodatage", StringType()),
    StructField("machine", StringType()),
    StructField("atelier", StringType()),
    StructField("temperature", DoubleType()),
    StructField("vibration", DoubleType()),
])

flux = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", args.broker)
    .option("subscribe", args.topic)
    .option("startingOffsets", "latest")
    .load()
)

mesures = (
    flux.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
    .select("m.*")
    .withColumn("horodatage", F.to_timestamp("horodatage"))
)

alertes = mesures.filter(F.col("temperature") > args.seuil)


def ecrire_alertes(lot, numero):
    documents = [r.asDict() for r in lot.collect()]
    if documents:
        MongoClient(args.uri)[args.base].alertes.insert_many(documents)
        print("lot", numero, ":", len(documents), "alerte(s) ecrite(s) dans MongoDB")


requete_alertes = (
    alertes.writeStream.foreachBatch(ecrire_alertes)
    .option("checkpointLocation", args.checkpoint + "/alertes")
    .start()
)

moyennes = (
    mesures.withWatermark("horodatage", "2 minutes")
    .groupBy(F.window("horodatage", "1 minute"), "machine")
    .agg(F.round(F.avg("temperature"), 1).alias("temp_moyenne"))
)

requete_moyennes = (
    moyennes.writeStream.outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", args.checkpoint + "/moyennes")
    .start()
)

spark.streams.awaitAnyTermination()
