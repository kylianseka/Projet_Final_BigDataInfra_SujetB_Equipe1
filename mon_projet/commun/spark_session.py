"""Fabrique de session Spark commune : UTC partout, peu de partitions (poste étudiant)."""
import os

from pyspark.sql import SparkSession


def build_spark(app_name: str, delta: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.hadoop.dfs.replication", "1")
    )
    if delta:
        # JAR Delta déjà présents dans pyspark/jars (labo/Dockerfile)
        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        account = os.environ.get("AZURE_STORAGE_ACCOUNT", "")
        if account:
            # Clé lue dans l'environnement (.env), jamais écrite dans le code
            builder = builder.config(
                f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net",
                os.environ["AZURE_STORAGE_KEY"],
            )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
