"""Tableau de bord Streamlit du flux en direct : lit les fenêtres d'1 minute écrites par la Brique 4.

Lecture seule sur MongoDB (aerien.vols_live, et aerien.stats_vols pour la comparaison historique).
Rafraîchissement automatique sans recharger la page (st.fragment).
Lancement : docker compose up -d tableau_de_bord, puis http://localhost:8501
"""
import os
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import streamlit as st
from pymongo import MongoClient
from pymongo.database import Database

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
DB_NAME = "aerien"
AIRPORTS = ["CDG", "ORY", "LYS", "NCE", "MRS", "TLS", "BOD", "NTE"]
PERIODS = {"5 dernières minutes": 5, "15 dernières minutes": 15, "1 heure": 60, "Tout": None}


@st.cache_resource
def get_database() -> Database:
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)[DB_NAME]


def load_windows(database: Database, airports: list[str], minutes: int | None) -> pd.DataFrame:
    query: dict = {"aeroport_depart": {"$in": airports}}
    projection = {"_id": 0, "debut": 1, "fin": 1, "aeroport_depart": 1, "nb_vols": 1, "retard_moy": 1}
    latest = database.vols_live.find_one(query, projection, sort=[("debut", -1)])
    if latest is None:
        return pd.DataFrame(columns=[*list(projection)[1:], "minute"])
    if minutes is not None:
        # Fenêtre relative à la dernière minute reçue, pas à l'horloge : un flux arrêté reste lisible
        query["debut"] = {"$gt": latest["debut"] - timedelta(minutes=minutes)}
    frame = pd.DataFrame(database.vols_live.find(query, projection).sort("debut", 1))
    frame["debut"] = pd.to_datetime(frame["debut"], utc=True)
    frame["fin"] = pd.to_datetime(frame["fin"], utc=True)
    # Libellé texte : Vega-Lite convertirait sinon les heures UTC dans le fuseau du navigateur
    frame["minute"] = frame["debut"].dt.strftime("%H:%M")
    return frame


def load_history_by_hour(database: Database, airports: list[str], hours: list[int]) -> pd.DataFrame:
    cursor = database.stats_vols.find(
        {"type": "aeroport_heure", "aeroport_depart": {"$in": airports}, "heure": {"$in": hours}},
        {"_id": 0, "aeroport_depart": 1, "heure": 1, "nb_vols": 1, "retard_moy": 1},
    )
    return pd.DataFrame(list(cursor), columns=["aeroport_depart", "heure", "nb_vols", "retard_moy"])


def weighted_delay(frame: pd.DataFrame) -> float:
    total = frame["nb_vols"].sum()
    return float((frame["nb_vols"] * frame["retard_moy"]).sum() / total) if total else 0.0


def comparison_table(windows: pd.DataFrame, history: pd.DataFrame) -> pd.DataFrame:
    live = windows.assign(pondere=windows["nb_vols"] * windows["retard_moy"]).groupby("aeroport_depart")
    result = pd.DataFrame({"vols_direct": live["nb_vols"].sum(), "retard_direct": live["pondere"].sum() / live["nb_vols"].sum()})
    if not history.empty:
        hist = history.assign(pondere=history["nb_vols"] * history["retard_moy"]).groupby("aeroport_depart")
        result["retard_historique_memes_heures"] = hist["pondere"].sum() / hist["nb_vols"].sum()
        result["ecart"] = result["retard_direct"] - result["retard_historique_memes_heures"]
    return result.round(2).sort_values("retard_direct", ascending=False)


st.set_page_config(page_title="Retards de vols en direct", layout="wide")
st.title("Retards de vols en direct")
st.caption("Fenêtres d'1 minute par aéroport de départ, calculées par Spark Structured Streaming depuis Kafka (heures UTC).")

with st.sidebar:
    period_label = st.selectbox("Période", list(PERIODS), index=1)
    selected_airports = st.multiselect("Aéroports", AIRPORTS, default=AIRPORTS)
    refresh_seconds = st.slider("Rafraîchissement (s)", 2, 30, 5)


@st.fragment(run_every=timedelta(seconds=refresh_seconds))
def live_view() -> None:
    if not selected_airports:
        st.warning("Sélectionner au moins un aéroport.")
        return
    try:
        database = get_database()
        windows = load_windows(database, selected_airports, PERIODS[period_label])
    except Exception as error:  # noqa: BLE001 : affiché à l'utilisateur, la page reste utilisable
        st.error(f"MongoDB injoignable ({MONGO_URI}) : {error}")
        return
    if windows.empty:
        st.info("Aucune fenêtre dans vols_live. Lancer la Brique 4 (streaming_vols.py) puis le producteur.")
        return

    last_start = windows["debut"].max()
    open_window = windows[windows["debut"] == last_start]
    closed = windows[windows["debut"] < last_start]
    last_closed = closed[closed["debut"] == closed["debut"].max()] if not closed.empty else open_window
    history = load_history_by_hour(database, selected_airports, sorted(windows["debut"].dt.hour.unique().tolist()))
    is_live = datetime.now(timezone.utc) - windows["fin"].max().to_pydatetime() < timedelta(minutes=2)

    status, minute, delay, versus = st.columns(4)
    status.metric("Flux", "en direct" if is_live else "arrêté", f"dernière minute {last_start:%H:%M}", delta_color="off")
    minute.metric("Vols, dernière minute complète", int(last_closed["nb_vols"].sum()))
    delay.metric("Retard moyen sur la période", f"{weighted_delay(windows):.2f} min")
    if not history.empty:
        history_delay = weighted_delay(history)
        versus.metric(
            "Historique aux mêmes heures", f"{history_delay:.2f} min",
            f"{weighted_delay(windows) - history_delay:+.2f} min en direct", delta_color="inverse",
        )

    left, right = st.columns(2)
    left.subheader("Retard moyen par minute")
    left.altair_chart(
        alt.Chart(windows).mark_line(point=True).encode(
            x=alt.X("minute:O", title="Minute (UTC)"),
            y=alt.Y("retard_moy:Q", title="Retard moyen (min)"),
            color=alt.Color("aeroport_depart:N", title="Aéroport"),
            tooltip=["aeroport_depart", "minute", "nb_vols", "retard_moy"],
        ),
        width="stretch",
    )
    right.subheader("Vols par minute")
    right.altair_chart(
        alt.Chart(windows).mark_bar().encode(
            x=alt.X("minute:O", title="Minute (UTC)"),
            y=alt.Y("sum(nb_vols):Q", title="Vols"),
            color=alt.Color("aeroport_depart:N", title="Aéroport"),
            tooltip=["aeroport_depart", "minute", "nb_vols"],
        ),
        width="stretch",
    )

    st.subheader("Direct comparé à l'historique aux mêmes heures")
    st.dataframe(comparison_table(windows, history), width="stretch")
    st.caption(
        f"Moyennes pondérées par le nombre de vols. La minute {last_start:%H:%M} est encore ouverte "
        "et sera mise à jour jusqu'au passage du watermark (2 minutes)."
    )


live_view()
