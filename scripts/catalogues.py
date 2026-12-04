"""Catalogues et modeles de donnees des trois sujets (A, B, C).
Ce fichier est partage par le generateur de l'historique et par le producteur du flux :
l'historique et le flux suivent donc les memes regles."""
import math
from datetime import datetime, timedelta

# ---------------------------------------------------------------- Sujet A : boutique en ligne
CATALOGUE_A = {
    "Informatique": [("Clavier", 49.9), ("Souris", 24.9), ("Ecran", 189.0), ("Casque", 79.9), ("Webcam", 59.9), ("Cle USB", 12.9)],
    "Maison": [("Lampe", 29.9), ("Coussin", 19.9), ("Cafetiere", 69.0), ("Aspirateur", 149.0), ("Plaid", 34.9), ("Vase", 24.5)],
    "Mode": [("T-shirt", 19.9), ("Jean", 59.9), ("Baskets", 89.0), ("Veste", 119.0), ("Echarpe", 24.9), ("Casquette", 17.9)],
    "Sport": [("Tapis de yoga", 24.9), ("Halteres", 39.9), ("Ballon", 19.9), ("Montre sport", 129.0), ("Gourde", 14.9), ("Raquette", 54.9)],
    "Livres": [("Roman", 9.9), ("BD", 14.5), ("Guide pratique", 22.9), ("Manuel", 34.9), ("Atlas", 29.9), ("Livre de poche", 7.9)],
}
POIDS_CATEGORIE_A = {"Informatique": 22, "Maison": 20, "Mode": 25, "Sport": 15, "Livres": 18}
QUANTITE_A = {  # quantites possibles et poids, par categorie
    "Informatique": ([1, 2, 3], [80, 15, 5]),
    "Maison": ([1, 2, 3, 4], [55, 25, 12, 8]),
    "Mode": ([1, 2, 3, 4], [40, 30, 20, 10]),
    "Sport": ([1, 2, 3], [60, 28, 12]),
    "Livres": ([1, 2, 3, 4, 5], [35, 30, 18, 10, 7]),
}
PAYS_A = ["France", "Belgique", "Suisse", "Allemagne", "Espagne", "Italie"]
POIDS_PAYS_A = [60, 10, 7, 9, 8, 6]


def poids_heure_commande(h):
    """Plus de commandes en soiree : heure creuse la nuit, pic entre 18 h et 22 h."""
    return 1 + 9 * math.exp(-((h - 20) ** 2) / 8) + 3 * math.exp(-((h - 12.5) ** 2) / 6) + (0.2 if 0 <= h < 6 else 0)


def commande(rng, quand):
    categorie = rng.choices(list(POIDS_CATEGORIE_A), weights=list(POIDS_CATEGORIE_A.values()))[0]
    produit, prix = rng.choices(CATALOGUE_A[categorie], weights=[30, 24, 18, 12, 9, 7])[0]
    valeurs, poids = QUANTITE_A[categorie]
    # le soir, les paniers sont un peu plus gros
    if quand.hour >= 18 and rng.random() < 0.18:
        quantite = min(valeurs[-1] + 1, rng.choices(valeurs, weights=poids)[0] + 1)
    else:
        quantite = rng.choices(valeurs, weights=poids)[0]
    return categorie, produit, prix, quantite


# ---------------------------------------------------------------- Sujet B : trafic aerien
AEROPORTS_DEPART = ["CDG", "ORY", "LYS", "NCE", "MRS", "TLS", "BOD", "NTE"]
POIDS_DEPART = [26, 14, 11, 14, 10, 9, 8, 8]
AEROPORTS_ARRIVEE = ["CDG", "ORY", "LYS", "NCE", "MRS", "TLS", "BOD", "NTE", "LHR", "MAD", "FCO", "BCN", "AMS", "FRA", "LIS", "DUB"]
POIDS_LIAISON = {  # liaisons tres frequentes : on veut un classement net
    ("CDG", "NCE"): 14, ("ORY", "NCE"): 10, ("CDG", "LYS"): 8, ("CDG", "MRS"): 9, ("ORY", "TLS"): 7,
    ("LYS", "CDG"): 5, ("NCE", "CDG"): 8,
}
COMPAGNIES = ["AeroNord", "SkyFrance", "BlueWing", "TransAlpes", "MistralAir", "EuroJet"]
POIDS_COMPAGNIE = [20, 24, 16, 12, 12, 16]
EFFET_AEROPORT = {"CDG": 0.45, "ORY": 0.30, "LYS": 0.0, "NCE": 0.10, "MRS": 0.0, "TLS": -0.30, "BOD": -0.30, "NTE": -0.40}
EFFET_COMPAGNIE = {"AeroNord": -0.45, "SkyFrance": 0.0, "BlueWing": 0.55, "TransAlpes": -0.20, "MistralAir": 0.10, "EuroJet": 0.30}


def effet_heure(h):
    """Les retards s'accumulent dans la journee."""
    if h < 7:
        return -0.6
    if h < 12:
        return -0.3
    if h < 17:
        return 0.1
    return 0.8


def poids_heure_vol(h):
    return 0.1 if h < 5 else (3 if 6 <= h <= 9 else (2.2 if 10 <= h <= 16 else (3 if 17 <= h <= 21 else 1)))


def vol(rng, quand):
    depart = rng.choices(AEROPORTS_DEPART, weights=POIDS_DEPART)[0]
    liaisons = [(a, POIDS_LIAISON.get((depart, a), 1)) for a in AEROPORTS_ARRIVEE if a != depart]
    arrivee = rng.choices([a for a, _ in liaisons], weights=[p for _, p in liaisons])[0]
    compagnie = rng.choices(COMPAGNIES, weights=POIDS_COMPAGNIE)[0]
    z = -1.55 + EFFET_AEROPORT[depart] + EFFET_COMPAGNIE[compagnie] + effet_heure(quand.hour)
    proba = 1 / (1 + math.exp(-z))
    if rng.random() < proba:
        retard = 15 + int(rng.expovariate(1 / 28))
    else:
        retard = max(0, int(rng.gauss(4, 4)))
        retard = min(retard, 14)
    return depart, arrivee, compagnie, retard


# ---------------------------------------------------------------- Sujet C : video a la demande
GENRES = ["Drame", "Comedie", "Action", "Documentaire", "Jeunesse"]
VIDEOS = []  # (video_id, genre, popularite)
for i in range(40):
    VIDEOS.append(("V%02d" % (i + 1), GENRES[i % 5], 1 / ((i // 5) + 1) ** 0.9))
APPAREILS = ["mobile", "ordinateur", "television"]
# profils d'abonnes : (nom, nombre d'abonnes, visionnages par abonne, duree moyenne, poids des appareils)
PROFILS_C = [
    ("occasionnel", 100, 22, 17, [70, 25, 5]),
    ("regulier", 140, 62, 42, [35, 25, 40]),
    ("assidu", 60, 170, 82, [10, 15, 75]),
]


def abonnes_c(rng):
    """Retourne la liste des abonnes : (id, profil, genre prefere)."""
    liste = []
    n = 0
    for nom, nb, _, _, _ in PROFILS_C:
        for _ in range(nb):
            n += 1
            liste.append(("U%03d" % n, nom, rng.choice(GENRES)))
    return liste


def visionnage(rng, abonne, quand=None):
    uid, profil, prefere = abonne
    _, _, _, duree_moy, poids_app = [p for p in PROFILS_C if p[0] == profil][0]
    candidates = VIDEOS if rng.random() > 0.45 else [v for v in VIDEOS if v[1] == prefere]
    video = rng.choices(candidates, weights=[v[2] for v in candidates])[0]
    appareil = rng.choices(APPAREILS, weights=poids_app)[0]
    duree = int(round(rng.gauss(duree_moy, duree_moy * 0.35)))
    duree = max(1, min(duree, 180))
    return uid, video[0], video[1], appareil, duree
