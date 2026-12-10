"""Noms et paramètres partagés par toutes les briques (Sujet B, trafic aérien)."""
import os
from typing import Final

HDFS_URI: Final[str] = "hdfs://hadoop:9000"
HDFS_DIR: Final[str] = "/projet/vols"
HISTORY_FILE: Final[str] = "vols_historique.csv"
LOCAL_COPY: Final[str] = "/donnees/copie_locale/vols_historique.csv"

KAFKA_BROKER: Final[str] = "kafka:9092"
KAFKA_TOPIC: Final[str] = "vols_live"

MONGO_URI: Final[str] = "mongodb://mongo:27017"
MONGO_DB: Final[str] = "aerien"
BATCH_COLLECTION: Final[str] = "stats_vols"
LIVE_COLLECTION: Final[str] = "vols_live"

CHECKPOINT_DIR: Final[str] = "/travail/checkpoints"

# Lac médaillon (Delta Lake). Racine locale par défaut ; abfss://... une fois Azure prêt (variable LAKE_ROOT).
LAKE_ACTIVE: Final[bool] = os.environ.get("LAKE_ACTIVE", "false").lower() == "true"
LAKE_ROOT: Final[str] = os.environ.get("LAKE_ROOT", "/travail/lac").rstrip("/")


def lake_path(layer: str, table: str) -> str:
    return f"{LAKE_ROOT}/{layer}/{table}"

DELAY_THRESHOLD_MIN: Final[int] = 15
MAX_DELAY_MIN: Final[int] = 600

AIRPORTS: Final[tuple[str, ...]] = ("CDG", "ORY", "LYS", "NCE", "MRS", "TLS", "BOD", "NTE")
DESTINATIONS: Final[tuple[str, ...]] = AIRPORTS + ("LHR", "MAD", "FCO", "BCN", "AMS", "FRA", "LIS", "DUB")
AIRLINES: Final[tuple[str, ...]] = ("AeroNord", "SkyFrance", "BlueWing", "TransAlpes", "MistralAir", "EuroJet")
STATUSES: Final[tuple[str, ...]] = ("retarde", "a_l_heure")
