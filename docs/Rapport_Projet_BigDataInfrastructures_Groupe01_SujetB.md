# Suivi des retards de vols : pipeline Big Data de bout en bout

**Projet final Big Data Infrastructures, Sujet B, Groupe 01**
Membres : *(à compléter)* · Exécution du 10 décembre 2026 · Soutenance le 18 décembre 2026
Code : dépôt GitHub `Projet_Final_BigDataInfra_SujetB_Equipe1`, dossier `mon_projet/`

---

## 1. Cas d'usage

Une autorité du trafic aérien suit les départs de 8 aéroports français (CDG, ORY, LYS, NCE, MRS, TLS, BOD, NTE) assurés par 6 compagnies. Un vol est **retardé** quand son retard atteint 15 minutes.

**Question à laquelle le pipeline répond** : quels aéroports et quelles compagnies concentrent les retards, et la situation en direct, minute par minute, s'écarte-t-elle de l'historique ?

| Source | Contenu | Volume |
|---|---|---|
| `vols_historique.csv` | `horodatage, vol_id, compagnie, aeroport_depart, aeroport_arrivee, retard_min, statut` | 15 000 vols, 1er octobre au 14 novembre 2026 |
| Topic Kafka `vols_live` | JSON `vol_id, compagnie, aeroport_depart, retard_min, horodatage` | environ 10 messages par seconde |

## 2. Architecture

```mermaid
flowchart LR
    CSV[vols_historique.csv] -- hdfs dfs -put --> HDFS[(HDFS<br/>/projet/vols)]
    HDFS -- hdfs dfs -get --> LOC[copie locale<br/>/donnees/copie_locale]
    LOC --> SB[Spark batch<br/>analyse_vols.py]
    SB -- upsert --> M1[(MongoDB aerien<br/>stats_vols)]
    PROD[producteur.py<br/>~10 msg/s] --> K[[Kafka vols_live<br/>3 partitions]]
    K --> SS[Spark Structured Streaming<br/>fenêtre 1 min x aéroport]
    SS -- foreachBatch + upsert --> M2[(MongoDB aerien<br/>vols_live)]
    LOC --> ML[MLlib<br/>régression logistique]
    M1 --> Q[requetes.py<br/>find, $group, $sort]
    M2 --> Q
```

Les quatre services (HDFS, Kafka, MongoDB, conteneur `labo` avec PySpark 3.5.3) tournent dans Docker ; la vérification fournie passe (capture A1). Choix transverses :

- **schéma explicite** partout (jamais d'`inferSchema`) et **validation** commune au batch et au streaming (`commun/qualite.py`) : aéroport et compagnie dans les listes connues, retard entre 0 et 600, horodatage valide, statut cohérent ; chaque ligne rejetée porte son motif et le nombre de rejets est journalisé ;
- **idempotence** : upsert MongoDB avec index unique, checkpoints Spark ; tous les scripts peuvent être relancés sans créer de doublon ;
- **UTC** pour toute la session Spark.

## 3. Réalisation et résultats

### Brique 1 : stockage HDFS

`commandes_hdfs.ps1` enchaîne `mkdir`, `put -f`, `ls`, `du`, `fsck` puis `get -f` (captures A2 et A3).

| Mesure (`fsck`) | Valeur |
|---|---|
| Taille | 891 001 octets (870,1 Ko) |
| Nombre de blocs | 1 (fichier inférieur à la taille de bloc de 128 Mo) |
| Réplication | 1 (cluster mono-nœud : un seul DataNode) |
| État | HEALTHY, 0 bloc manquant ou corrompu |

La copie locale fait 15 001 lignes (en-tête compris) et `cmp` confirme qu'elle est identique à l'original.

### Brique 2 : traitement batch avec Spark

`analyse_vols.py` lit la copie locale : 15 000 lignes lues, **15 000 valides, 0 rejet** (capture A4).

| Aéroport | Vols | Retard moyen (min) | % retardés |
|---|---:|---:|---:|
| CDG | 3 921 | 16,04 | 30,83 |
| ORY | 2 040 | 13,81 | 28,09 |
| MRS | 1 518 | 13,20 | 23,32 |
| NCE | 2 111 | 12,92 | 23,54 |
| LYS | 1 628 | 12,25 | 23,46 |
| TLS | 1 402 | 11,05 | 17,76 |
| BOD | 1 191 | 10,95 | 17,63 |
| NTE | 1 189 | 10,41 | 16,48 |

| Compagnie | Vols | % retardés |
|---|---:|---:|
| BlueWing | 2 408 | 32,93 |
| EuroJet | 2 343 | 29,49 |
| MistralAir | 1 853 | 25,80 |
| SkyFrance | 3 557 | 23,08 |
| TransAlpes | 1 863 | 21,52 |
| AeroNord | 2 976 | 16,33 |

**Top 5 des liaisons** : CDG → NCE (1 244), CDG → MRS (840), NCE → CDG (769), CDG → LYS (736), ORY → NCE (727).

Les résultats sont écrits dans `stats_vols` (211 documents : 8 aéroports, 6 compagnies, 5 liaisons, 192 couples aéroport x heure). Une seconde exécution donne « 0 inséré ou modifié, 211 au total » : le job est bien idempotent.

### Brique 3 : ingestion Kafka

`creer_topic.ps1` crée `vols_live` avec `--if-not-exists`, 3 partitions, réplication 1, puis contrôle la réception avec `kafka-console-consumer` (capture A5). Exemple de message reçu (partition 1, clé `MRS`) :

```json
{"vol_id": "LV000003", "compagnie": "EuroJet", "aeroport_depart": "MRS", "retard_min": 3, "horodatage": "2026-12-10T13:34:49"}
```

La clé Kafka est l'aéroport : tous les vols d'un même aéroport vont dans la même partition, ce qui garantit leur ordre. Avec 8 clés sur 3 partitions, la charge est inégale entre partitions.

### Brique 4 : Spark Structured Streaming

`streaming_vols.py` lit le topic (`startingOffsets=latest`), décode le JSON avec `from_json` et un schéma explicite, convertit `horodatage` avec `to_timestamp`, valide les messages, applique un watermark de 2 minutes, puis groupe par `window(horodatage, "1 minute")` et `aeroport_depart` (`nb_vols`, `retard_moy`). Le job a été lancé **avant** le producteur (capture A6).

| Mesure de l'exécution | Valeur |
|---|---|
| Durée du flux | 270 s de publication, job arrêté après 330 s |
| Messages publiés | 2 687 |
| Micro-batches | 354 |
| Fenêtres dans MongoDB | **40** (5 minutes x 8 aéroports) |
| Messages rejetés | 0 |

En mode `update`, une fenêtre ouverte est réémise à chaque micro-batch : le journal montre « 0 créée(s), 8 mise(s) à jour ». C'est l'**upsert** sur (`debut`, `aeroport_depart`), protégé par un index unique, qui évite les doublons (l'exemple FabriConnect utilisait `insert_many`).

### Brique 5 : stockage des résultats dans MongoDB

Collections : `stats_vols` (Brique 2) et `vols_live` (champs `debut`, `fin`, `aeroport_depart`, `nb_vols`, `retard_moy`). Requêtes de `requetes.py` (capture A7) :

**(a) Fenêtres de CDG** : `find({"aeroport_depart": "CDG"}).sort("debut", 1)`

| Début (UTC) | Fin | Vols | Retard moyen |
|---|---|---:|---:|
| 13:36 | 13:37 | 94 | 12,18 |
| 13:37 | 13:38 | 154 | 18,31 |
| 13:38 | 13:39 | 156 | 11,70 |
| 13:39 | 13:40 | 136 | 13,35 |
| 13:40 | 13:41 | 144 | 13,92 |

**(b) Retard moyen par aéroport** (`$group` puis `$sort`), comparé à l'historique :

| Aéroport | Vols en direct | Retard direct (pondéré) | Historique global | Historique à 13 h UTC |
|---|---:|---:|---:|---:|
| ORY | 389 | 14,20 | 13,81 | 11,08 |
| CDG | 684 | 14,05 | 16,04 | 14,38 |
| LYS | 282 | 13,98 | 12,25 | 10,05 |
| NCE | 376 | 13,82 | 12,92 | 14,56 |
| BOD | 217 | 11,12 | 10,95 | 8,61 |
| MRS | 286 | 9,17 | 13,20 | 14,54 |
| TLS | 245 | 8,66 | 11,05 | 8,00 |
| NTE | 208 | 8,30 | 10,41 | 10,62 |

Deux remarques :

- La moyenne demandée (`$avg` de `retard_moy`) est une **moyenne de moyennes**. Nous calculons aussi la moyenne **pondérée** par `nb_vols`, qui est la vraie moyenne par vol ; l'écart reste faible ici car les fenêtres ont des tailles proches.
- La comparaison juste se fait avec l'historique **de la même heure** : les retards s'accumulent dans la journée (environ 12 à 17 % de vols retardés le matin, 33 à 40 % le soir), donc la moyenne globale sur 24 h n'est pas comparable à 5 minutes de flux à 13 h. CDG est très proche (14,05 contre 14,38). Les écarts plus forts (MRS, LYS) s'expliquent par le petit nombre de vols de part et d'autre : quelques centaines de vols en direct, et seulement 46 (BOD) à 199 (CDG) vols historiques par aéroport à cette heure, sur 45 jours.

### Brique 6 (bonus) : machine learning avec Spark MLlib

`modele_retards.py` : `Pipeline` StringIndexer, OneHotEncoder, VectorAssembler, `LogisticRegression` sur la compagnie, l'aéroport de départ et l'heure (encodée en catégorie, car son effet n'est pas linéaire). Découpage 80/20 avec graine fixe : 12 058 vols d'apprentissage, 2 942 de test (capture A8).

| Mesure (jeu de test) | Modèle | Modèle naïf « toujours à l'heure » |
|---|---:|---:|
| **AUC ROC** | **0,664** | 0,5 |
| Accuracy (seuil 0,5) | 0,750 | 0,744 |
| Rappel des retards (seuil 0,5) | 0,072 | 0 |
| Rappel des retards (seuil 0,3) | 0,488 | 0 |

**Pourquoi l'accuracy seule serait trompeuse** : 24,5 % des vols sont retardés, donc un modèle qui répond toujours « à l'heure » obtient déjà 74,4 % d'accuracy sur le test sans rien apprendre. Notre modèle n'atteint que 75,0 %, et au seuil 0,5 il ne détecte que 7 % des retards. L'AUC mesure autre chose : la probabilité qu'un vol retardé reçoive un score plus élevé qu'un vol à l'heure, quel que soit le seuil. À 0,664, le modèle classe nettement mieux que le hasard ; en abaissant le seuil à 0,3, il détecte près de la moitié des retards, au prix de 552 fausses alertes. Les trois variables expliquent une partie du risque de retard, mais le tirage aléatoire du retard limite la performance atteignable.

## 4. Limites

- **Données synthétiques et stationnaires** : pas de météo, de saison ni de dérive ; les conclusions illustrent la méthode.
- **Cluster mono-nœud** : réplication 1, aucune tolérance aux pannes démontrée.
- **Le flux ne contient ni destination ni statut** : le statut est recalculé, les analyses par liaison restent historiques.
- **Le producteur renumérote `vol_id` à chaque lancement** : un identifiant n'est pas unique entre deux exécutions, il faut le combiner avec l'horodatage pour dédoublonner.
- **Fenêtres en mode `update`** : une fenêtre est réécrite plusieurs fois avant sa fermeture ; la valeur dans MongoDB n'est définitive qu'après le passage du watermark.

## 5. Suite prévue

- Lac de données en **architecture médaillon** (Bronze, Silver, Gold) au format **Delta Lake** sur **Azure Data Lake Storage Gen2**, alimenté par le batch et le streaming.
- Tableaux de bord **Power BI** (mode Import) sur la couche Gold.
- **Volet cloud** : équivalents managés de HDFS, Kafka, Spark et MongoDB, avec coûts relevés sur les calculateurs officiels, sources et dates.

## Ordre de lancement

1. `docker compose up -d --build` puis `docker exec labo python /scripts/verifier_environnement.py`
2. `.\mon_projet\brique1_stockage\commandes_hdfs.ps1`
3. `docker exec labo python /travail/brique2_batch/analyse_vols.py`
4. `.\mon_projet\brique3_ingestion\creer_topic.ps1`
5. `docker exec labo python /travail/brique4_streaming/streaming_vols.py --duree 330` (laisser démarrer environ 30 s)
6. `docker exec labo python /scripts/producteur.py --sujet B --duree 270`
7. `docker exec labo python /travail/brique5_mongodb/requetes.py`
8. `docker exec labo python /travail/brique6_ml_bonus/modele_retards.py`

---

## Annexe : captures d'exécution

**A1. Environnement Docker et vérification**

![Environnement](captures/brique0_environnement.png)

**A2. Brique 1 : interface web HDFS, dossier /projet/vols**

![Interface HDFS](captures/brique1_hdfs_interface_web.png)

**A3. Brique 1 : dépôt, fsck et copie locale**

![HDFS](captures/brique1_hdfs.png)

**A4. Brique 2 : analyse Spark et écriture dans stats_vols**

![Batch Spark](captures/brique2_batch.png)

**A5. Brique 3 : création du topic et contrôle de la réception**

![Kafka](captures/brique3_kafka.png)

**A6. Brique 4 : job de streaming (lots écrits par upsert) et producteur**

![Streaming](captures/brique4_streaming.png)

![Producteur](captures/brique4_producteur.png)

**A7. Brique 5 : requêtes MongoDB**

![MongoDB](captures/brique5_mongodb.png)

**A8. Brique 6 : régression logistique MLlib**

![MLlib](captures/brique6_ml.png)
