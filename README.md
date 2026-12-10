# Projet final Big Data Infrastructures : Sujet B, Équipe 1

**Trafic aérien : suivi des retards de vols**

Pipeline Big Data de bout en bout (HDFS, Spark, Kafka, Spark Structured Streaming, MongoDB) réalisé dans le cadre du module *Big Data Infrastructures* (ECE, Master). Soutenance le **18 décembre 2026**.

Membres de l'équipe : *(à compléter)*

Rapport du projet avec résultats et captures : [docs/Rapport_Projet_BigDataInfrastructures_Groupe01_SujetB.pdf](docs/Rapport_Projet_BigDataInfrastructures_Groupe01_SujetB.pdf) ([source Markdown](docs/Rapport_Projet_BigDataInfrastructures_Groupe01_SujetB.md)).

Rapport de cadrage (analyse du problème et stack retenue) : [docs/rapport_probleme_et_stack.md](docs/rapport_probleme_et_stack.md), version PDF : [docs/rapport_probleme_et_stack.pdf](docs/rapport_probleme_et_stack.pdf).

---

## Question à laquelle le pipeline répond

> Quels aéroports de départ et quelles compagnies concentrent les retards, d'abord sur l'historique des vols, puis en direct, minute par minute ?

## Contexte

Une autorité du trafic aérien suit les départs de vols de huit aéroports français (CDG, ORY, LYS, NCE, MRS, TLS, BOD, NTE) assurés par six compagnies. Elle veut archiver l'historique des vols, mesurer les retards en direct et consulter les résultats dans une base de données.

## Architecture

```mermaid
flowchart LR
    CSV["donnees/vols_historique.csv<br/>(~15 000 vols)"] -->|hdfs dfs -put| HDFS[("HDFS<br/>/projet/vols")]
    HDFS -->|hdfs dfs -get<br/>copie locale| B2["Brique 2<br/>Spark batch"]
    B2 -->|stats_vols| MDB[("MongoDB")]

    PROD["scripts/producteur.py<br/>~10 msg/s"] -->|JSON| K[["Kafka<br/>topic vols_live<br/>3 partitions"]]
    K --> B4["Brique 4<br/>Spark Structured Streaming<br/>fenêtre 1 min / aéroport"]
    B4 -->|foreachBatch + upsert<br/>vols_live| MDB

    B2 -.->|bonus| ML["Brique 6<br/>MLlib : régression logistique"]
```

| Brique | Rôle | Outil |
|---|---|---|
| 1. Stockage | Dépôt de l'historique dans HDFS, vérification (`ls`, `fsck`), copie locale | HDFS |
| 2. Traitement batch | Agrégations sur l'historique avec des DataFrames | Spark |
| 3. Ingestion | Topic de 3 partitions, publication du flux en continu | Kafka |
| 4. Streaming | Agrégats par aéroport et fenêtre fixe de 1 minute | Spark Structured Streaming |
| 5. Stockage des résultats | Écriture et requêtes des résultats | MongoDB |
| 6. Bonus ML | Classification des vols retardés | Spark MLlib |

## Noms utilisés

| Élément | Nom |
|---|---|
| Fichier historique | `vols_historique.csv` |
| Dossier HDFS | `/projet/vols` |
| Topic Kafka | `vols_live` (3 partitions) |
| Collection MongoDB (batch) | `stats_vols` |
| Collection MongoDB (streaming) | `vols_live` (champs `debut`, `fin`, `aeroport_depart`, `nb_vols`, `retard_moy`) |

## Données

**Historique** (`donnees/vols_historique.csv`, 15 000 lignes) :

| Colonne | Description |
|---|---|
| `horodatage` | date et heure du départ |
| `vol_id` | identifiant du vol |
| `compagnie` | compagnie aérienne |
| `aeroport_depart` | code de l'aéroport de départ |
| `aeroport_arrivee` | code de l'aéroport d'arrivée |
| `retard_min` | retard en minutes |
| `statut` | `retarde` si `retard_min >= 15`, `a_l_heure` sinon |

**Flux en direct** (topic `vols_live`, environ 10 messages par seconde) :

```json
{"vol_id": "LV000050", "compagnie": "SkyFrance", "aeroport_depart": "CDG", "retard_min": 8, "horodatage": "2026-11-27T10:31:20"}
```

## Organisation du dépôt

```
.
├── docker-compose.yml          # les 4 services : hadoop, kafka, mongo, labo
├── hadoop/                     # image HDFS (NameNode + DataNode)
├── labo/                       # image de travail : Python, PySpark 3.5.3, pymongo, MLlib
├── donnees/                    # vols_historique.csv (monté en /donnees)
├── scripts/                    # producteur.py, verifier_environnement.py (monté en /scripts)
├── exemples_FabriConnect/      # exemples du cours à adapter
└── mon_projet/                 # notre code (monté en /travail dans le conteneur labo)
    ├── brique1_stockage/       # commandes HDFS
    ├── brique2_batch/          # analyse Spark de l'historique
    ├── brique3_ingestion/      # création du topic et publication du flux
    ├── brique4_streaming/      # Spark Structured Streaming
    ├── brique5_mongodb/        # requêtes MongoDB
    └── brique6_ml_bonus/       # MLlib (facultatif)
```

## Prérequis

- Docker Desktop (6 Go de mémoire minimum alloués)
- PowerShell sous Windows (Git Bash déforme les chemins des commandes `docker exec`)

## Démarrage de l'environnement

```powershell
docker compose up -d --build
```

```powershell
docker compose ps
```

```powershell
docker exec labo python /scripts/verifier_environnement.py
```

Les quatre services doivent être `running` et le test doit se terminer par « Tout est prêt. »

| Service | Adresse |
|---|---|
| HDFS | `hdfs://hadoop:9000` (interface web : http://localhost:9870) |
| Kafka | `kafka:9092` |
| MongoDB | `mongodb://mongo:27017` (depuis l'hôte : `localhost:27017`) |
| Spark | dans le conteneur `labo` |

## Ordre de lancement du pipeline

> Section complétée au fil de l'avancement des briques.

1. **Brique 1 (HDFS)** : dépôt de `vols_historique.csv` dans `/projet/vols`, vérification avec `hdfs dfs -ls` et `hdfs fsck`, puis copie locale avec `hdfs dfs -get`.
2. **Brique 2 (Spark batch)** : lecture de la copie locale, calcul du nombre de vols et du retard moyen par aéroport, du taux de retard par compagnie et des 5 liaisons les plus fréquentes, écriture dans `stats_vols`.
3. **Brique 3 (Kafka)** : création du topic `vols_live` (3 partitions), vérification avec `kafka-console-consumer`.
4. **Brique 4 (Streaming)** : lancer le job Spark Structured Streaming **avant** le producteur.
5. **Publication du flux** :
   ```powershell
   docker exec labo python /scripts/producteur.py --sujet B
   ```
   Options : `--debit 20`, `--duree 300`. Laisser tourner plusieurs minutes pour obtenir plusieurs fenêtres.
6. **Brique 5 (MongoDB)** : requêtes sur `vols_live` (fenêtres de CDG avec `find`, retard moyen par aéroport avec `$group` puis `$sort`).
7. **Brique 6 (bonus)** : régression logistique MLlib, évaluation par AUC ROC.

## Choix techniques

- **Lecture batch** : Spark lit la copie locale récupérée depuis HDFS, comme demandé par la fiche.
- **Schéma explicite** : le JSON du flux est décodé avec `from_json` et un schéma déclaré ; `horodatage` est converti avec `to_timestamp`.
- **Idempotence** : l'écriture dans MongoDB se fait avec pymongo dans un `foreachBatch`, en **upsert** sur la clé (`debut`, `aeroport_depart`), pour pouvoir rejouer le job sans créer de doublons.
- **Partitionnement Kafka** : le producteur utilise `aeroport_depart` comme clé, donc tous les messages d'un même aéroport vont dans la même partition.

## Résultats obtenus

*(à compléter : retard moyen par aéroport, taux de retard par compagnie, top 5 des liaisons, exemples de fenêtres en direct, comparaison historique / direct. Détails dans le rapport.)*

## Bonus

- **Brique 6, machine learning** : prédire si un vol est retardé à partir de la compagnie, de l'aéroport de départ et de l'heure (régression logistique, découpage 80/20, AUC ROC). Environ un vol sur quatre est retardé : un modèle qui prédit toujours « à l'heure » atteindrait déjà environ 75 % d'accuracy, ce qui rend cette métrique trompeuse seule.
- **Volet cloud** : équivalents managés de HDFS, Kafka, Spark et MongoDB chez un fournisseur cloud et comparaison de coût avec l'installation locale *(à compléter, avec sources et dates)*.

## Livrables

| Livrable | Fichier |
|---|---|
| Code source | ce dépôt |
| Schéma d'architecture | `Schema_Architecture_Groupe01_SujetB.pdf` |
| Rapport (2 à 4 pages) | `Rapport_Projet_BigDataInfrastructures_Groupe01_SujetB.pdf` |
| Support de soutenance | `Soutenance_Groupe01_SujetB.pptx` |
| Démonstration de secours | `Demo_Groupe01_SujetB.mp4` |

## Limites et améliorations possibles

*(à compléter)*

## Arrêt

```powershell
docker compose down
```

Ne jamais utiliser `docker compose down -v` : cette commande supprime les volumes HDFS et MongoDB.
