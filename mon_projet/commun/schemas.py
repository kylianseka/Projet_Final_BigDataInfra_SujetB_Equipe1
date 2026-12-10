"""Schémas explicites : on ne laisse jamais Spark deviner les types (pas d'inferSchema)."""
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# Historique lu en texte : la conversion et la validation sont faites par commun.qualite,
# ce qui permet de rejeter une ligne mal formée avec un motif au lieu de la perdre en silence.
HISTORY_CSV_SCHEMA = StructType([
    StructField("horodatage", StringType()),
    StructField("vol_id", StringType()),
    StructField("compagnie", StringType()),
    StructField("aeroport_depart", StringType()),
    StructField("aeroport_arrivee", StringType()),
    StructField("retard_min", StringType()),
    StructField("statut", StringType()),
])

LIVE_JSON_SCHEMA = StructType([
    StructField("vol_id", StringType()),
    StructField("compagnie", StringType()),
    StructField("aeroport_depart", StringType()),
    StructField("retard_min", IntegerType()),
    StructField("horodatage", StringType()),
])
