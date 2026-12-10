# Rapport de cadrage : suivi des retards de vols

**Projet final Big Data Infrastructures, Sujet B, Équipe 1**
*Rédigé le 4 décembre 2026. Soutenance le 18 décembre 2026.*

---

## 1. Résumé

Une autorité du trafic aérien veut savoir **où, chez qui et quand** les vols partent en retard, sur l'historique comme en direct. Le projet construit un pipeline Big Data de bout en bout qui répond à cette question, en deux étages :

1. **Le pipeline imposé par la fiche**, exécuté en local dans Docker : HDFS pour archiver, Spark pour l'analyse batch, Kafka pour le flux, Spark Structured Streaming pour les fenêtres d'une minute, MongoDB pour stocker et interroger les résultats.
2. **Une extension analytique cloud** : un lac de données en **architecture médaillon** (Bronze, Silver, Gold) au format **Delta Lake** sur **Azure Data Lake Storage Gen2**, alimenté par le batch et par le flux, et restitué dans **Power BI** en mode Import.

Les mêmes programmes Spark alimentent les deux étages : il n'y a qu'un seul code de traitement à maintenir et à expliquer en soutenance.

---

## 2. Le problème

### 2.1 Contexte métier

L'autorité suit les départs de **8 aéroports français** (CDG, ORY, LYS, NCE, MRS, TLS, BOD, NTE) assurés par **6 compagnies** (AeroNord, SkyFrance, BlueWing, TransAlpes, MistralAir, EuroJet), vers 16 destinations françaises et européennes. Un vol est dit **retardé** quand son retard au départ atteint **15 minutes ou plus**.

### 2.2 Questions auxquelles le pipeline répond

| # | Question | Horizon | Brique |
|---|---|---|---|
| Q1 | Quels aéroports ont le plus de vols et le retard moyen le plus élevé ? | historique | 2 |
| Q2 | Quelles compagnies ont le taux de vols retardés le plus fort ? | historique | 2 |
| Q3 | Quelles sont les liaisons les plus fréquentes ? | historique | 2 |
| Q4 | Minute par minute, combien de vols partent de chaque aéroport et avec quel retard moyen ? | direct | 4, 5 |
| Q5 | La situation en direct est-elle meilleure ou pire que l'historique ? | direct vs historique | 5, Power BI |
| Q6 | Peut-on prédire qu'un vol sera retardé à partir de sa compagnie, de son aéroport et de son heure ? | prédictif | 6 (bonus) |
| Q7 | À quelle heure de la journée les retards s'aggravent-ils ? | historique | Power BI |

### 2.3 Ce qui est exigé, et ce qui est ajouté

| Élément | Statut | Évaluation |
|---|---|---|
| Briques 1 à 5 (HDFS, Spark batch, Kafka, Streaming, MongoDB) | **imposé**, outils non substituables | cœur de la note |
| Brique 6 (régression logistique MLlib, AUC ROC) | facultatif | jusqu'à +2 points |
| Volet cloud : équivalents managés et comparaison de coût, sources datées | facultatif, **écrit seulement** | jusqu'à +1 point |
| Lac médaillon Delta sur ADLS Gen2 + Power BI | **ajout de l'équipe** | valeur en soutenance, illustre concrètement le volet cloud |

**Règle de conduite** : l'extension s'ajoute à côté du pipeline imposé, elle ne remplace rien. Les briques 1 à 5 sont livrées et vérifiées avant de commencer l'extension.

---

## 3. Les données

### 3.1 Historique : `donnees/vols_historique.csv`

| Propriété | Valeur mesurée |
|---|---|
| Volume | 15 000 lignes, 872 Ko |
| Période | 2026-10-01 00:04 → 2026-11-14 23:54 (45 jours) |
| Schéma | `horodatage, vol_id, compagnie, aeroport_depart, aeroport_arrivee, retard_min, statut` |
| Qualité | 0 valeur vide, 0 doublon de `vol_id`, 0 incohérence entre `statut` et `retard_min` |
| Retard | moyenne 13,3 min, maximum 220 min |
| Vols retardés | **24,5 %** |

**Retards par aéroport de départ**

| Aéroport | Vols | Retard moyen (min) | % retardés |
|---|---:|---:|---:|
| CDG | 3 921 | 16,0 | 30,8 |
| ORY | 2 040 | 13,8 | 28,1 |
| MRS | 1 518 | 13,2 | 23,3 |
| NCE | 2 111 | 12,9 | 23,5 |
| LYS | 1 628 | 12,2 | 23,5 |
| TLS | 1 402 | 11,0 | 17,8 |
| BOD | 1 191 | 10,9 | 17,6 |
| NTE | 1 189 | 10,4 | 16,5 |

**Retards par compagnie**

| Compagnie | Vols | Retard moyen (min) | % retardés |
|---|---:|---:|---:|
| BlueWing | 2 408 | 16,6 | 32,9 |
| EuroJet | 2 343 | 15,4 | 29,5 |
| MistralAir | 1 853 | 13,9 | 25,8 |
| SkyFrance | 3 557 | 12,6 | 23,1 |
| TransAlpes | 1 863 | 12,2 | 21,5 |
| AeroNord | 2 976 | 10,0 | 16,3 |

**Top 5 des liaisons** : CDG → NCE (1 244), CDG → MRS (840), NCE → CDG (769), CDG → LYS (736), ORY → NCE (727).

**Effet de l'heure** : le taux de vols retardés passe d'environ 12 à 17 % le matin à environ 23 % l'après-midi, puis **33 à 40 % à partir de 17 h**. Les retards s'accumulent au fil de la journée.

*Ces chiffres ont été calculés en Python directement sur le CSV pour le cadrage ; la Brique 2 les recalculera avec Spark et doit retrouver les mêmes valeurs, ce qui servira de test de non-régression.*

### 3.2 Flux : topic `vols_live`

```json
{"vol_id": "LV000050", "compagnie": "SkyFrance", "aeroport_depart": "CDG", "retard_min": 8, "horodatage": "2026-11-27T10:31:20"}
```

| Propriété | Conséquence pour la conception |
|---|---|
| ~10 messages/s, soit ~600 vols par minute | fenêtres d'une minute bien remplies (~150 vols pour CDG, ~45 pour NTE) |
| Clé Kafka = `aeroport_depart` | un aéroport reste dans la même partition ; 8 clés sur 3 partitions : répartition inégale, mais ordre garanti par aéroport |
| Ni `aeroport_arrivee` ni `statut` | le statut est **recalculé** (`retard_min >= 15`) ; l'arrivée reste vide pour le live |
| Horodatage UTC sans fuseau | session Spark forcée en UTC ; conversion en heure de Paris seulement dans Power BI |
| `vol_id` **renuméroté à partir de LV000001 à chaque lancement du producteur** | `vol_id` n'est pas unique entre deux lancements : la clé de dédoublonnage live est (`vol_id`, `horodatage`) |
| Messages émis dans l'ordre, sans retardataires | watermark court (2 minutes) suffisant pour purger l'état |

### 3.3 Ce que révèle le générateur

`scripts/catalogues.py` tire le retard d'un modèle logistique : `z = -1,55 + effet_aéroport + effet_compagnie + effet_heure`. L'historique et le flux suivent ces mêmes règles. Conséquences :

- la régression logistique de la Brique 6 est le bon modèle pour ces données ; l'AUC sera correcte mais pas parfaite (le tirage reste aléatoire) ;
- le direct doit ressembler à l'historique, avec un écart expliqué par l'**heure de la démonstration** (une démo à 14 h ne compare pas avec une moyenne sur 24 h : Power BI comparera le direct à l'historique **de la même tranche horaire**) ;
- les données sont synthétiques et stationnaires (pas de météo, de saison ni de dérive) : c'est une limite à citer.

---

## 4. Contraintes et exigences non fonctionnelles

| Exigence | Traduction concrète |
|---|---|
| Idempotence | tout job peut être relancé sans doublon : upsert MongoDB, `MERGE` Delta, checkpoints Spark |
| Pas de confiance dans l'entrée | schéma explicite, contrôle des domaines (8 aéroports, 6 compagnies, retard >= 0), table des rejets |
| Traçabilité des volumes | chaque job journalise lignes lues, écrites, rejetées ; aucune donnée perdue en silence |
| Sécurité | aucun secret dans le code ; identifiants Azure dans `.env` (ignoré par git, le dépôt est **public**) |
| Reproductibilité | environnement Docker fourni, versions des dépendances épinglées |
| Ressources | poste étudiant, Docker limité à ~6 Go : `spark.sql.shuffle.partitions = 3`, mode local |
| Délai | 14 jours ; la partie notée passe en premier |

---

## 5. Stack retenue

### 5.1 Vue d'ensemble

```mermaid
flowchart LR
    subgraph SRC[Sources]
        CSV[vols_historique.csv]
        PROD[producteur.py<br/>10 msg/s]
    end

    subgraph LOCAL[Local : Docker, imposé par la fiche]
        HDFS[(HDFS<br/>/projet/vols)]
        K[[Kafka<br/>vols_live, 3 partitions]]
        SB[Spark batch<br/>PySpark 3.5.3]
        SS[Spark Structured Streaming<br/>fenêtre 1 min]
        M[(MongoDB<br/>stats_vols, vols_live)]
    end

    subgraph AZ[Azure Data Lake Storage Gen2 : Delta Lake]
        BR[(Bronze<br/>brut)]
        SI[(Silver<br/>validé, unifié)]
        GO[(Gold<br/>étoile + agrégats)]
    end

    PBI[Power BI Desktop<br/>mode Import]

    CSV -- put --> HDFS -- get --> SB
    PROD --> K --> SS
    SB -- upsert --> M
    SS -- foreachBatch upsert --> M
    SB -- append --> BR
    SS -- append --> BR
    BR -- MERGE --> SI -- recalcul --> GO
    GO -- DeltaLake.Table --> PBI
```

### 5.2 Choix par fonction

| Fonction | Outil retenu | Rôle | Pourquoi | Alternatives écartées |
|---|---|---|---|---|
| Archivage brut | **HDFS** (Hadoop, conteneur `hadoop`) | dépôt de l'historique dans `/projet/vols` | imposé (Brique 1) | aucune |
| Ingestion du flux | **Apache Kafka 3.9** (KRaft) | topic `vols_live`, 3 partitions | imposé (Brique 3) ; découple le producteur du traitement | Event Hubs (cloud, doublonne Kafka) |
| Transformation batch | **PySpark 3.5.3** (DataFrames) | agrégats historiques, construction Silver et Gold | imposé (Brique 2) ; même moteur pour tout le pipeline | pandas (ne passe pas à l'échelle, hors sujet) |
| Streaming | **Spark Structured Streaming** | fenêtres d'une minute, écriture MongoDB et Bronze | imposé (Brique 4) ; même API que le batch | Kafka Streams, Flink (hors cours) |
| Stockage opérationnel | **MongoDB 7.0** + pymongo | collections `stats_vols`, `vols_live`, requêtes | imposé (Brique 5) | aucune |
| Format du lac | **Delta Lake** (`delta-spark` 3.x, compatible Spark 3.5) | tables Bronze, Silver, Gold | transactions ACID, `MERGE` pour l'idempotence, time travel, schéma imposé à l'écriture | Parquet simple (pas de `MERGE`), Iceberg (moins d'intégration Power BI) |
| Stockage cloud | **Azure Data Lake Storage Gen2** (`abfss://`, pilote `hadoop-azure`) | conteneurs `bronze`, `silver`, `gold` | coût limité au stockage, espace de noms hiérarchique, connecteur Power BI natif | S3 ou GCS (Power BI moins direct), OneLake/Fabric (capacité payante) |
| Machine learning | **Spark MLlib** | régression logistique, AUC ROC | imposé pour la Brique 6 | scikit-learn (hors consigne) |
| Restitution | **Power BI Desktop**, mode **Import** | 5 pages de tableaux de bord | connecteur ADLS natif ; le `.pbix` fonctionne hors ligne pendant la soutenance | DirectQuery (impossible sur ADLS sans moteur SQL en plus), Direct Lake (Fabric) |
| Exécution | **scripts PowerShell** ordonnés + `docker exec` | ordre de lancement reproductible | simple, lisible en soutenance | Airflow (lourd pour 14 jours) |
| Versionnement | **Git + GitHub** (dépôt public) | code, docs | livrable « dépôt Git » accepté par la fiche | |

### 5.3 Pourquoi Import et pas DirectQuery dans Power BI

Le connecteur ADLS Gen2 de Power BI ne fonctionne qu'en Import. Un DirectQuery imposerait un moteur SQL supplémentaire (raccourci Fabric en Direct Lake, Synapse SQL serverless, Databricks SQL), avec un coût et un risque réseau le jour de la démonstration. Microsoft recommande d'ailleurs l'Import pour le reporting sur Synapse serverless. Le direct sera montré par un **rafraîchissement** du rapport pendant que le flux tourne.

Point technique : pointer Power BI sur le dossier d'une table Delta liste les fichiers Parquet sans lire le journal `_delta_log`, ce qui peut faire lire d'anciennes versions après un `MERGE`. Les tables Gold seront donc chargées avec la fonction Power Query **`DeltaLake.Table`**, qui interprète le journal.

---

## 6. Détail de la solution, étape par étape

### 6.1 Ingestion

**Batch (Brique 1)**

| Étape | Commande | Preuve pour le rapport final |
|---|---|---|
| Dépôt | `hdfs dfs -mkdir -p /projet/vols` puis `hdfs dfs -put /donnees/vols_historique.csv /projet/vols/` | |
| Vérification | `hdfs dfs -ls /projet/vols` et `hdfs fsck /projet/vols/vols_historique.csv -files -blocks -locations` | taille, nombre de blocs (1, le fichier fait moins de 128 Mo), réplication (1, cluster mono-nœud) |
| Copie locale | `hdfs dfs -get /projet/vols/vols_historique.csv /donnees/copie_locale/` | Spark lit **cette copie**, comme le demande la fiche |

**Flux (Brique 3)**

| Étape | Commande |
|---|---|
| Création du topic | `kafka-topics.sh --create --topic vols_live --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092` |
| Contrôle | `kafka-topics.sh --describe` puis `kafka-console-consumer.sh --topic vols_live --from-beginning --max-messages 5` |
| Publication | `docker exec labo python /scripts/producteur.py --sujet B` (lancé **après** le job de streaming) |

### 6.2 Couche Bronze : la donnée telle qu'elle est arrivée

| Table | Alimentée par | Colonnes | Mode |
|---|---|---|---|
| `bronze/vols_historique` | job batch, depuis la copie locale | 7 colonnes du CSV **en texte** + `_fichier_source`, `_date_ingestion` | écrasement de la partition du jour (rejouable) |
| `bronze/vols_live` | job streaming | `valeur_json` brute, `cle_kafka`, `partition`, `offset`, `timestamp_kafka`, `_date_ingestion` | append continu, checkpoint dédié (exactement une fois) |

Aucune transformation métier en Bronze : si une règle Silver change, on rejoue depuis Bronze.

### 6.3 Couche Silver : la donnée validée et unifiée

Table `silver/vols` : historique et direct dans un même schéma.

| Colonne | Type | Origine |
|---|---|---|
| `vol_id` | string | les deux |
| `horodatage_utc` | timestamp | `to_timestamp` |
| `compagnie`, `aeroport_depart` | string | les deux |
| `aeroport_arrivee` | string, vide pour le direct | historique seulement |
| `retard_min` | int | les deux |
| `est_retarde` | boolean | **recalculé** : `retard_min >= 15` |
| `heure`, `date` | int, date | dérivés de `horodatage_utc` |
| `liaison` | string | `aeroport_depart-aeroport_arrivee` (historique) |
| `source` | `historique` / `live` | technique |

**Règles de qualité** (toute ligne qui échoue va dans `silver/rejets` avec son motif, et le compte est journalisé) :

1. champs obligatoires non vides ;
2. `horodatage` convertible en timestamp ;
3. `aeroport_depart` parmi les 8 codes, `compagnie` parmi les 6 noms ;
4. `retard_min` entier, compris entre 0 et 600 ;
5. pour l'historique : `statut` cohérent avec `retard_min` (contrôle, pas correction) ;
6. dédoublonnage : `vol_id` pour l'historique, (`vol_id`, `horodatage_utc`) pour le direct.

Écriture par **`MERGE`** sur la clé de dédoublonnage : relancer le job ne crée aucun doublon.

### 6.4 Couche Gold : prête pour Power BI

**Modèle en étoile**

| Table | Grain | Contenu |
|---|---|---|
| `fait_vols` | un vol | clés vers les dimensions, `retard_min`, `est_retarde`, `source` |
| `fait_fenetres_live` | une fenêtre d'une minute x un aéroport | `debut`, `fin`, `aeroport_depart`, `nb_vols`, `retard_moy`, `nb_retardes` |
| `dim_aeroport` | un aéroport | code, ville, coordonnées (table de référence statique, pour la carte) |
| `dim_compagnie` | une compagnie | nom |
| `dim_date` | un jour | date, jour de semaine, semaine |
| `dim_heure` | une heure (0 à 23) | heure, tranche (matin, après-midi, soir) |

**Agrégats** (repris par la Brique 2 et poussés aussi dans MongoDB `stats_vols`) : `agg_aeroport`, `agg_compagnie`, `agg_liaisons_top5`, `agg_heure`.

Gold est **recalculée entièrement** à chaque exécution à partir de Silver (quelques milliers de lignes, recalcul de quelques secondes) : plus simple et plus sûr qu'une mise à jour incrémentale.

### 6.5 Streaming (Brique 4)

```
Kafka vols_live
  → readStream (startingOffsets = latest)
  → from_json(schéma explicite) + to_timestamp(horodatage)
  → withWatermark(horodatage, 2 minutes)
  → groupBy(window(horodatage, 1 minute), aeroport_depart)
  → agg(count = nb_vols, avg(retard_min) = retard_moy)
  → foreachBatch : upsert MongoDB vols_live, clé (debut, aeroport_depart)
```

En parallèle, une **seconde requête** du même job écrit les messages bruts dans `bronze/vols_live`. Chaque requête a son propre dossier de checkpoint. Le passage Bronze → Silver → Gold du direct est fait par un job lancé à la demande (déclencheur `availableNow`), avant chaque rafraîchissement Power BI.

### 6.6 MongoDB (Brique 5)

| Collection | Contenu | Clé d'upsert / index |
|---|---|---|
| `stats_vols` | résultats de la Brique 2 (un document par indicateur et par valeur : aéroport, compagnie, liaison) | (`type`, `cle`) |
| `vols_live` | `debut`, `fin`, `aeroport_depart`, `nb_vols`, `retard_moy` | index unique (`debut`, `aeroport_depart`) |

Requêtes demandées :

- `db.vols_live.find({aeroport_depart: "CDG"}).sort({debut: 1})`
- `db.vols_live.aggregate([{$group: {_id: "$aeroport_depart", retard_moy: {$avg: "$retard_moy"}, nb_fenetres: {$sum: 1}}}, {$sort: {retard_moy: -1}}])`

Nuance à expliquer : cette moyenne est une **moyenne de moyennes de fenêtres**. La moyenne exacte pondère chaque fenêtre par `nb_vols` (somme de `retard_moy x nb_vols` divisée par la somme de `nb_vols`) ; les deux seront présentées.

### 6.7 Power BI

**Mesures DAX principales**

```
Nb vols         = COUNTROWS(fait_vols)
Retard moyen    = AVERAGE(fait_vols[retard_min])
Taux de retard  = DIVIDE(CALCULATE([Nb vols], fait_vols[est_retarde] = TRUE()), [Nb vols])
Écart au direct = [Retard moyen live] - [Retard moyen historique même heure]
```

**Pages**

| Page | Visuels | Question |
|---|---|---|
| Vue d'ensemble | cartes KPI (vols, retard moyen, taux), carte des aéroports | Q1, Q2 |
| Aéroports et compagnies | barres classées, matrice aéroport x compagnie du taux de retard | Q1, Q2 |
| Heure de la journée | courbe du taux de retard par heure | Q7 |
| Liaisons | top liaisons, retard moyen par liaison | Q3 |
| Direct vs historique | fenêtres d'une minute par aéroport, comparées à l'historique de la même heure | Q4, Q5 |

Les horodatages sont convertis de l'UTC vers l'heure de Paris dans Power Query.

### 6.8 Machine learning (Brique 6, bonus)

| Élément | Choix |
|---|---|
| Données | `silver/vols`, partie historique (15 000 vols) |
| Variables | `compagnie`, `aeroport_depart` (StringIndexer + OneHotEncoder), `heure` (OneHotEncoder : l'effet n'est pas linéaire) |
| Cible | `est_retarde` |
| Modèle | `LogisticRegression` dans un `Pipeline` MLlib |
| Découpage | 80 % apprentissage, 20 % test, graine fixée |
| Évaluation | `BinaryClassificationEvaluator` (AUC ROC), matrice de confusion, comparaison avec le modèle naïf |

Pourquoi l'accuracy trompe : un modèle qui répond toujours « à l'heure » obtient déjà ~75,5 % d'accuracy sans rien apprendre, et ne détecte aucun retard. L'AUC mesure la capacité à **classer** un vol retardé au-dessus d'un vol à l'heure, indépendamment du seuil et du déséquilibre des classes.

---

## 7. Organisation du code prévue

```
mon_projet/
├── commun/              # session Spark (UTC, Delta, ADLS), schémas, règles qualité, logs
├── brique1_stockage/    # commandes_hdfs.ps1
├── brique2_batch/       # analyse_vols.py       → MongoDB stats_vols + Bronze historique
├── brique3_ingestion/   # creer_topic.ps1
├── brique4_streaming/   # streaming_vols.py     → MongoDB vols_live + Bronze live
├── brique5_mongodb/     # requetes.py
├── brique6_ml_bonus/    # modele_retards.py
└── medaillon/           # silver_vols.py, gold_modele.py, dim_aeroport.csv
docs/                    # ce rapport, schéma d'architecture, rapport final
```

---

## 8. Configuration et sécurité

| Variable (`.env`) | Usage |
|---|---|
| `AZURE_STORAGE_ACCOUNT` | nom du compte de stockage ADLS Gen2 |
| `AZURE_STORAGE_KEY` ou jeton SAS à durée limitée | écriture Spark vers `abfss://` |
| `LAKE_ACTIVE` (`true` / `false`) | désactive l'écriture cloud : le pipeline imposé tourne même sans réseau |

- Le fichier `.env` est ignoré par git ; un `.env.example` sans valeur documente les variables.
- Power BI accède au stockage avec le compte Azure de l'utilisateur, via le rôle **Storage Blob Data Reader** (le connecteur exige RBAC ; les ACL ne suffisent pas).
- L'image `labo` reçoit deux dépendances épinglées : `delta-spark` (série 3.x compatible Spark 3.5) et `hadoop-azure` (même version que le client Hadoop embarqué par PySpark 3.5.3, à confirmer au premier build).

---

## 9. Ordre d'exécution cible

1. `docker compose up -d --build`, puis `verifier_environnement.py`
2. Brique 1 : dépôt HDFS, `fsck`, copie locale
3. Brique 2 : analyse batch → `stats_vols` + Bronze historique
4. Brique 3 : création du topic `vols_live`
5. Brique 4 : lancement du job de streaming
6. Lancement du producteur, plusieurs minutes
7. Brique 5 : requêtes MongoDB
8. Médaillon : Silver puis Gold (`availableNow`)
9. Power BI : actualisation
10. Brique 6 : modèle MLlib

---

## 10. Volet cloud (bonus) : grille de comparaison

| Brique locale | Azure | AWS | Google Cloud |
|---|---|---|---|
| HDFS | ADLS Gen2 | S3 | Cloud Storage |
| Kafka | Event Hubs (API Kafka) | Amazon MSK | Managed Service for Apache Kafka |
| Spark | Azure Databricks / Synapse Spark | EMR / Glue | Dataproc |
| MongoDB | Cosmos DB for MongoDB | DocumentDB | MongoDB Atlas (place de marché) |

Les prix seront relevés sur les calculateurs officiels, **avec l'URL et la date de consultation**, et comparés au coût local (matériel existant, électricité, temps d'administration). Aucun chiffre n'est avancé tant qu'il n'a pas été vérifié.

---

## 11. Planning (4 au 18 décembre)

| Jours | Phase | Livrable |
|---|---|---|
| J1 | Socle : `.gitattributes`, environnement Docker vérifié | services en état `running` |
| J2 à J4 | Briques 1 à 5 | pipeline imposé de bout en bout |
| J5 | Brique 6 | AUC, explication |
| J6 à J8 | Médaillon Bronze, Silver, Gold | tables Delta sur ADLS |
| J9 à J10 | Power BI | `.pbix` avec 5 pages |
| J11 | Volet cloud | tableau des coûts sourcé |
| J12 à J13 | Schéma PDF, rapport final, vidéo de secours | livrables nommés selon la fiche |
| J14 | Répétition de la soutenance | |

Répartition indicative (fiche) : stockage (HDFS, MongoDB, lac), traitement (Spark, Kafka, streaming), restitution (Power BI, schéma, rapport). Chaque membre doit pouvoir expliquer tout le pipeline.

---

## 12. Risques

| Risque | Probabilité | Impact | Réponse |
|---|---|---|---|
| L'extension retarde la partie notée | moyenne | élevé | briques 1 à 5 terminées avant tout travail cloud |
| Dépendances Delta / Azure incompatibles avec Spark 3.5.3 | moyenne | moyen | versions épinglées, test sur une branche, `LAKE_ACTIVE=false` en repli |
| Pas de réseau le jour J | moyenne | moyen | pipeline imposé 100 % local, `.pbix` en Import, vidéo de secours |
| Doublons MongoDB en mode `update` | élevée si non traité | moyen | upsert sur (`debut`, `aeroport_depart`) + index unique |
| Collision de `vol_id` entre deux lancements du producteur | certaine | moyen | clé (`vol_id`, `horodatage`) en Silver |
| Clé Azure publiée dans le dépôt public | faible | élevé | `.env` ignoré, SAS à durée limitée, revue avant chaque commit |
| Fins de ligne CRLF sur `entrypoint.sh` après un clone Windows | élevée | moyen | `.gitattributes` au J1 |
| Mémoire Docker insuffisante (code 137) | moyenne | moyen | 6 Go minimum, 3 partitions de shuffle |

---

## 13. Limites connues dès le cadrage

- Données **synthétiques** et stationnaires : les conclusions illustrent la méthode, pas la réalité du trafic aérien.
- Cluster **mono-nœud** : réplication 1, aucune tolérance aux pannes démontrée.
- Le direct ne contient ni destination ni statut : les analyses par liaison restent historiques.
- Power BI en Import : le direct est visible après rafraîchissement, pas en continu.
- La moyenne MongoDB par aéroport sur les fenêtres est une moyenne de moyennes si elle n'est pas pondérée.

---

## Sources

Consultées le 4 décembre 2026 :

- Fiche de projet *Big Data Infrastructures*, Projet final Master (Caplogy).
- [Connecteur Azure Data Lake Storage Gen2, Power Query](https://learn.microsoft.com/en-us/power-query/connectors/data-lake-storage)
- [Fonction DeltaLake.Table, Power Query M](https://learn.microsoft.com/en-us/powerquery-m/deltalake-table)
- [Bonnes pratiques Synapse SQL serverless](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/best-practices-serverless-sql-pool)
- [Direct Lake, Microsoft Fabric](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-develop)
