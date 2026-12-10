# Power BI : modèle, mesures DAX et pages du rapport

Source : couche Gold du lac Delta sur ADLS Gen2, lue avec [requetes_power_query.pq](requetes_power_query.pq) en mode Import.

## Relations (toutes en plusieurs à un, filtre unidirectionnel)

| Table de faits | Colonne | Dimension | Colonne |
|---|---|---|---|
| fait_vols | aeroport_depart | dim_aeroport | code |
| fait_vols | compagnie | dim_compagnie | compagnie |
| fait_vols | date | dim_date | date |
| fait_vols | heure | dim_heure | heure |
| fait_fenetres_live | aeroport_depart | dim_aeroport | code |
| fait_fenetres_live | heure | dim_heure | heure |

Marquer `dim_date` comme table de dates. Passer `dim_aeroport[latitude]` et `[longitude]` en catégorie Latitude et Longitude.

## Mesures DAX (table `fait_vols`)

```dax
Nb vols = COUNTROWS ( fait_vols )

Retard moyen (min) = AVERAGE ( fait_vols[retard_min] )

Nb vols retardés = CALCULATE ( [Nb vols], fait_vols[est_retarde] = TRUE () )

Taux de retard = DIVIDE ( [Nb vols retardés], [Nb vols] )

Retard moyen historique = CALCULATE ( [Retard moyen (min)], fait_vols[source] = "historique" )
```

## Mesures DAX (table `fait_fenetres_live`)

```dax
Vols en direct = SUM ( fait_fenetres_live[nb_vols] )

-- Moyenne pondérée par le nombre de vols de chaque fenêtre : une moyenne de moyennes
-- donnerait le même poids à une fenêtre de 14 vols et à une fenêtre de 135 vols.
Retard moyen direct = DIVIDE (
    SUMX ( fait_fenetres_live, fait_fenetres_live[nb_vols] * fait_fenetres_live[retard_moy] ),
    [Vols en direct]
)

Taux de retard direct = DIVIDE ( SUM ( fait_fenetres_live[nb_retardes] ), [Vols en direct] )

-- Comparaison aux mêmes heures : les retards montent dans la journée (12 % le matin, 35 % le soir),
-- comparer le direct de 14 h à la moyenne sur 24 h serait biaisé.
Retard historique mêmes heures =
CALCULATE (
    [Retard moyen historique],
    TREATAS ( VALUES ( fait_fenetres_live[heure] ), dim_heure[heure] )
)

Écart direct vs historique = [Retard moyen direct] - [Retard historique mêmes heures]
```

Format : `Taux de retard` et `Taux de retard direct` en pourcentage à 1 décimale, les retards à 2 décimales.

## Pages du rapport

| Page | Visuels |
|---|---|
| 1. Vue d'ensemble | Cartes : Nb vols, Retard moyen, Taux de retard. Barres : taux de retard par aéroport, puis par compagnie. Carte : aéroports (taille = Nb vols, couleur = Taux de retard). Segments : compagnie, mois |
| 2. Rythme de la journée | Courbe : taux de retard par `dim_heure[heure]`. Matrice : aéroport x tranche (matin, après-midi, soir). Tableau : `agg_liaisons_top5` |
| 3. Direct | Courbe : retard moyen par minute (`debut`), une série par aéroport. Barres groupées : Retard moyen direct et Retard historique mêmes heures par aéroport. Carte : Écart direct vs historique |

## Actualisation

Après chaque exécution du pipeline (`silver_vols.py` puis `gold_modele.py`), cliquer sur **Actualiser** dans Power BI Desktop : les tables Gold sont relues en entier (mode Import).
