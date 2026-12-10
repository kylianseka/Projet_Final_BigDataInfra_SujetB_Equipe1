"""Validation des vols : sépare les lignes valides des rejets, chaque rejet portant son motif."""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from commun import config


def _rejection_reason(is_history: bool) -> Column:
    required = ["horodatage", "vol_id", "compagnie", "aeroport_depart", "retard_min"]
    if is_history:
        required += ["aeroport_arrivee", "statut"]
    delay = F.col("retard_int")

    reason = F.when(
        F.greatest(*[F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "") for c in required]),
        "champ_manquant",
    )
    reason = reason.when(F.col("horodatage_ts").isNull(), "horodatage_invalide")
    reason = reason.when(~F.col("aeroport_depart").isin(*config.AIRPORTS), "aeroport_inconnu")
    reason = reason.when(~F.col("compagnie").isin(*config.AIRLINES), "compagnie_inconnue")
    reason = reason.when(delay.isNull() | (delay < 0) | (delay > config.MAX_DELAY_MIN), "retard_invalide")
    if is_history:
        expected = F.when(delay >= config.DELAY_THRESHOLD_MIN, "retarde").otherwise("a_l_heure")
        reason = reason.when(~F.col("aeroport_arrivee").isin(*config.DESTINATIONS), "arrivee_inconnue")
        reason = reason.when(F.col("statut") != expected, "statut_incoherent")
    return reason


def validate_flights(raw: DataFrame, is_history: bool) -> tuple[DataFrame, DataFrame]:
    """Retourne (valides typés, rejets avec motif_rejet). Fonctionne en batch comme en streaming."""
    typed = (
        raw.withColumn("horodatage_ts", F.to_timestamp("horodatage"))
        .withColumn("retard_int", F.col("retard_min").cast("int"))
        .withColumn("motif_rejet", _rejection_reason(is_history))
    )
    rejected = typed.filter(F.col("motif_rejet").isNotNull())

    columns = [
        F.col("horodatage_ts").alias("horodatage"),
        "vol_id",
        "compagnie",
        "aeroport_depart",
        F.col("retard_int").alias("retard_min"),
        (F.col("retard_int") >= config.DELAY_THRESHOLD_MIN).alias("est_retarde"),
    ]
    if is_history:
        columns.insert(4, "aeroport_arrivee")
    valid = typed.filter(F.col("motif_rejet").isNull()).select(*columns)
    return valid, rejected
