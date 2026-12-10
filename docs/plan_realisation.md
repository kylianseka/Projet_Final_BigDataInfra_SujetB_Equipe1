# Plan de réalisation : Sujet B, suivi des retards de vols

*Rédigé le 9 décembre 2026. Soutenance le 18 décembre 2026 : **9 jours** de travail.*
*Référence : [rapport_probleme_et_stack.md](rapport_probleme_et_stack.md) (problème, stack, schémas des couches).*

**Stack** : pipeline local imposé (HDFS, Kafka, PySpark 3.5.3, Structured Streaming, MongoDB 7.0) + lac médaillon **Delta Lake** sur **Azure Data Lake Storage Gen2**, batch et live + **Power BI en Import**.

**Complexité globale : ÉLEVÉE** (délai court, extension cloud non triviale). La partie notée (phases 0 à 3) passe avant tout le reste.

---

## 1. Exigences reformulées

1. Briques 1 à 5 conformes **à la lettre** à la fiche (noms, commandes, champs, requêtes).
2. Brique 6 : régression logistique MLlib, 80/20, AUC ROC, explication de l'accuracy trompeuse.
3. Lac médaillon Delta (Bronze, Silver, Gold) alimenté par l'historique **et** le flux, sur ADLS Gen2.
4. Power BI en Import sur Gold via `DeltaLake.Table`, 5 pages.
5. Bonus cloud : équivalents managés et coûts sourcés et datés.
6. Livrables nommés selon la fiche : code, schéma PDF, rapport 2 à 4 pages, vidéo de secours.
7. Transverse : idempotence, validation des entrées, volumes et rejets journalisés, aucun secret dans le code.

---

## 2. Conventions à suivre (ancrées dans le dépôt)

| Catégorie | Source | Convention retenue |
|---|---|---|
| Arguments | `exemples_FabriConnect/batch_spark.py:5-9` | `argparse` avec valeurs par défaut pour chemins, URI, broker |
| Session Spark | `exemples_FabriConnect/streaming_alertes.py:17-23` | `appName` explicite, `session.timeZone=UTC`, `shuffle.partitions=3`, `setLogLevel("WARN")` |
| Journalisation | `exemples_FabriConnect/batch_spark.py:19-21` | `print` des volumes lus et écartés, à chaque étape |
| Accès MongoDB | `exemples_FabriConnect/vers_mongo.py:16` | `MongoClient(uri)[base].collection` ; **upsert** au lieu du `drop` + `insert_many` de l'exemple |
| Streaming | `exemples_FabriConnect/streaming_alertes.py:46-65` | `foreachBatch` + checkpoint par requête ; **upsert** au lieu de `insert_many` |
| ML | `exemples_FabriConnect/entrainer_modele.py:21-58` | `Pipeline` StringIndexer + OneHotEncoder (`handleInvalid="keep"`) + VectorAssembler, `BinaryClassificationEvaluator`, affichage du modèle naïf |
| Vérifications | `scripts/verifier_environnement.py:5-12` | fonction `test(nom, fonction)` qui affiche `OK` / `ECHEC` : reprise pour nos scripts de contrôle |
| Tests automatisés | aucun dans le dépôt | **pas de framework de test** dans l'image ; la validation se fait par scripts de contrôle (ci-dessus) et par comparaison aux chiffres de référence du rapport de cadrage |

**Hypothèse de nommage** : les noms imposés par la fiche restent en français (topic, collections, dossiers HDFS, champs). Les identifiants du code (fonctions, variables) sont en anglais avec type hints, conformément à tes règles globales.
**Hypothèse** : base MongoDB nommée `aerien` (la fiche ne la nomme pas).

---

## 3. Fichiers à créer ou modifier

| Fichier | Action | Phase |
|---|---|---|
| `.gitattributes` | CREATE : fins de ligne LF pour `*.sh`, `Dockerfile`, `*.py` | 0 |
| `.env.example` | CREATE : variables sans valeur | 0 |
| `mon_projet/commun/config.py` | CREATE : constantes (topic, collections, chemins, domaines valides), lecture du `.env` | 1 |
| `mon_projet/commun/spark_session.py` | CREATE : fabrique de session (UTC, Delta et ADLS si `LAKE_ACTIVE=true`) | 1 |
| `mon_projet/commun/schemas.py` | CREATE : schémas explicites CSV et JSON | 1 |
| `mon_projet/commun/qualite.py` | CREATE : règles de validation, séparation valides / rejets avec motif | 1 |
| `mon_projet/brique1_stockage/commandes_hdfs.ps1` | CREATE | 1 |
| `mon_projet/brique2_batch/analyse_vols.py` | CREATE | 1 |
| `mon_projet/brique3_ingestion/creer_topic.ps1` | CREATE | 1 |
| `mon_projet/brique4_streaming/streaming_vols.py` | CREATE | 2 |
| `mon_projet/brique5_mongodb/requetes.py` | CREATE | 2 |
| `mon_projet/controles/verifier_pipeline.py` | CREATE : contrôles de bout en bout | 1 à 4 |
| `mon_projet/brique6_ml_bonus/modele_retards.py` | CREATE | 3 |
| `labo/Dockerfile` | UPDATE : `delta-spark`, JAR Delta et `hadoop-azure` épinglés | 4 |
| `docker-compose.yml` | UPDATE : `env_file: .env` pour `labo` | 4 |
| `mon_projet/medaillon/bronze_historique.py` | CREATE | 4 |
| `mon_projet/medaillon/silver_vols.py` | CREATE | 4 |
| `mon_projet/medaillon/gold_modele.py` | CREATE | 4 |
| `mon_projet/medaillon/dim_aeroport.csv` | CREATE : 8 aéroports (code, ville, latitude, longitude) | 4 |
| `powerbi/Suivi_Retards_Vols.pbix` | CREATE (manuel, Power BI Desktop) | 5 |
| `powerbi/requetes_power_query.md` | CREATE : code M (`DeltaLake.Table`) et mesures DAX, versionnés en texte | 5 |
| `docs/comparaison_cloud.md` | CREATE | 6 |
| `docs/Schema_Architecture_Groupe01_SujetB.pdf` | CREATE | 7 |
| `docs/Rapport_Projet_BigDataInfrastructures_Groupe01_SujetB.pdf` | CREATE | 7 |
| `mon_projet/README.md` | CREATE à partir de `README_modele.md` (exigé par la fiche) | 7 |
| `README.md` | UPDATE : ordre de lancement final, résultats | 7 |

---

## 4. Phases et tâches

### Phase 0 : socle (9 décembre, ~2 h) · complexité FAIBLE

**T0.1 Fins de ligne**
- Action : `.gitattributes` (`* text=auto`, `*.sh text eol=lf`, `Dockerfile text eol=lf`), puis renormalisation.
- Valider : `git ls-files --eol hadoop/entrypoint.sh` affiche `i/lf w/lf`.

**T0.2 Environnement Docker**
- Action : Docker Desktop à 6 Go minimum, `docker compose up -d --build`.
- Valider : `docker compose ps` (4 services `running`) puis `docker exec labo python /scripts/verifier_environnement.py` se termine par « Tout est prêt. ».

**T0.3 Configuration**
- Action : `.env.example` avec `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_KEY`, `LAKE_ACTIVE=false`.
- Valider : `git check-ignore .env` renvoie `.env`.

> Commit proposé : « Ajoute la normalisation des fins de ligne et le modèle de configuration »

### Phase 1 : briques 1, 2, 3 (9 et 10 décembre) · complexité MOYENNE

**T1.1 Code commun**
- Action : `config.py`, `spark_session.py`, `schemas.py`, `qualite.py`. `qualite.py` expose une fonction qui retourne `(valides, rejets)` avec une colonne `motif_rejet` (champs vides, aéroport ou compagnie hors domaine, retard hors 0 à 600, horodatage invalide, statut incohérent).
- Mirror : session de `streaming_alertes.py:17-23`.
- Valider : `docker exec labo python -c "import sys; sys.path.insert(0,'/travail'); from commun import config, schemas, qualite"` sans erreur.

**T1.2 Brique 1 : HDFS**
- Action : `commandes_hdfs.ps1` enchaîne `mkdir -p /projet/vols`, `put -f`, `ls`, `fsck ... -files -blocks -locations` (sortie sauvegardée dans `docs/preuves/fsck.txt`), `get` vers `/donnees/copie_locale/` (après suppression de l'ancienne copie dans le conteneur, pour rester rejouable).
- Valider : `fsck` affiche `HEALTHY`, 1 bloc, réplication 1 ; le fichier local fait 15 001 lignes.

**T1.3 Brique 2 : batch**
- Action : `analyse_vols.py` lit la **copie locale** avec le schéma explicite, valide, puis calcule (a) nb vols et retard moyen par aéroport, (b) taux de retard % par compagnie, (c) top 5 des liaisons. Écrit dans `aerien.stats_vols` par **upsert** sur (`type`, `cle`). Affiche lignes lues, valides, rejetées, documents écrits.
- Mirror : `batch_spark.py`, `vers_mongo.py` (sans `drop`).
- Valider : valeurs identiques au rapport de cadrage (CDG 3 921 vols et 16,0 min ; BlueWing 32,9 % ; CDG → NCE 1 244) ; relancer le job **ne change pas** `count_documents`.

**T1.4 Brique 3 : Kafka**
- Action : `creer_topic.ps1` : `kafka-topics.sh --create --if-not-exists --topic vols_live --partitions 3 --replication-factor 1`, puis `--describe`.
- Valider : `--describe` affiche `PartitionCount: 3` ; avec le producteur en marche, `kafka-console-consumer.sh --max-messages 5` montre 5 messages JSON (le premier est copié dans `docs/preuves/exemple_message.json`).

**T1.5 Script de contrôle**
- Action : `verifier_pipeline.py` sur le modèle de `verifier_environnement.py` : fichier HDFS présent, topic à 3 partitions, `stats_vols` non vide.
- Valider : toutes les lignes `OK`.

> Commits proposés : « Ajoute le code commun de configuration, schémas et qualité », « Réalise les briques HDFS, batch Spark et Kafka »

### Phase 2 : briques 4 et 5 (11 décembre) · complexité MOYENNE

**T2.1 Brique 4 : streaming**
- Action : `streaming_vols.py` : `readStream` Kafka (`startingOffsets=latest`), `from_json` avec schéma explicite, `to_timestamp`, filtre qualité (lignes invalides comptées et journalisées), `withWatermark("horodatage", "2 minutes")`, `groupBy(window(..., "1 minute"), "aeroport_depart")`, `nb_vols`, `retard_moy` arrondi à 2 décimales, mode `update`. `foreachBatch` : `bulk_write` d'`UpdateOne(..., upsert=True)` sur (`debut`, `aeroport_depart`) ; index unique créé au démarrage. Checkpoint `/travail/checkpoints/vols_live_v1`.
- Mirror : `streaming_alertes.py:38-65`.
- Valider : job lancé **avant** `producteur.py --sujet B --duree 300` ; au bout de 5 minutes, `vols_live` contient au moins 4 fenêtres par aéroport, sans doublon sur (`debut`, `aeroport_depart`).

**T2.2 Brique 5 : requêtes MongoDB**
- Action : `requetes.py` exécute (a) `find({"aeroport_depart": "CDG"})` trié par `debut` ; (b) `$group` par aéroport avec `$avg` de `retard_moy`, puis `$sort` ; (b') moyenne pondérée par `nb_vols` ; (c) tableau comparatif live vs `stats_vols`. Sorties copiées dans `docs/preuves/`.
- Valider : la comparaison live / historique tombe dans des ordres de grandeur cohérents (écart expliqué par l'heure de la démo).

> Commit proposé : « Réalise le streaming par fenêtre d'une minute et les requêtes MongoDB »

**Jalon A (11 décembre au soir)** : pipeline imposé complet de bout en bout. **Rien ne démarre sur le cloud avant ce jalon.**

### Phase 3 : Brique 6, ML (12 décembre matin) · complexité FAIBLE

**T3.1 Modèle**
- Action : `modele_retards.py` : label `retard_min >= 15`, variables `compagnie`, `aeroport_depart`, `heure` (encodée en catégorie), `randomSplit([0.8, 0.2], seed=42)`, `LogisticRegression`, AUC, matrice de confusion au seuil 0,5, accuracy du modèle naïf (~75,5 %).
- Mirror : `entrainer_modele.py` (régression logistique seule).
- Valider : AUC nettement supérieure à 0,5 ; le texte explicatif est prêt pour le rapport.

> Commit proposé : « Ajoute le modèle de classification des vols retardés »

### Phase 4 : lac médaillon Delta sur ADLS (12 au 14 décembre) · complexité ÉLEVÉE

**T4.1 Provisionnement Azure (manuel, par toi)**
- Action : compte de stockage **avec espace de noms hiérarchique**, conteneurs `bronze`, `silver`, `gold`, rôle *Storage Blob Data Reader* sur ton compte pour Power BI, alerte de budget. Clé ou SAS à durée limitée dans `.env`.
- Valider : `az storage fs list` (ou le portail) montre les 3 conteneurs.

**T4.2 Image `labo` avec Delta et ABFS (sur une branche `feature/lac-delta`)**
- Action : épingler `delta-spark` (série 3.x compatible Spark 3.5.3) et télécharger dans l'image les JAR `delta-spark_2.12`, `delta-storage`, `hadoop-azure` (même version que le client Hadoop de PySpark 3.5.3, à lire dans `pyspark/jars` au build), avec la même mécanique `curl` que le Dockerfile actuel. `env_file: .env` dans `docker-compose.yml`.
- Valider : un script d'essai écrit puis relit une table Delta de 3 lignes, en local **et** sur `abfss://bronze@<compte>.dfs.core.windows.net/` ; `verifier_environnement.py` reste vert.
- Repli si bloquant après une demi-journée : lac Delta **local** (`/travail/lac/`) ; Power BI lit le dossier local ; le pipeline reste identique, seul le chemin change.

**T4.3 Bronze**
- Action : `bronze_historique.py` (CSV en texte + `_fichier_source`, `_date_ingestion`, écrasement rejouable) ; dans `streaming_vols.py`, **seconde requête** `writeStream.format("delta")` vers `bronze/vols_live` (JSON brut + `partition`, `offset`, `timestamp_kafka`), checkpoint dédié, activée seulement si `LAKE_ACTIVE=true`.
- Valider : nombre de lignes Bronze historique = 15 000 ; Bronze live croît pendant le flux ; relance sans doublon (checkpoint).

**T4.4 Silver**
- Action : `silver_vols.py` : lit Bronze (historique en batch, live en `availableNow`), applique `qualite.py`, unifie les schémas, `MERGE` sur `vol_id` (historique) et (`vol_id`, `horodatage_utc`) (live) ; rejets vers `silver/rejets`. Journalise lus, insérés, mis à jour, rejetés.
- Valider : deux exécutions successives laissent le même nombre de lignes ; `lus = valides + rejets`.

**T4.5 Gold**
- Action : `gold_modele.py` recalcule en entier `fait_vols`, `fait_fenetres_live`, `dim_aeroport`, `dim_compagnie`, `dim_date`, `dim_heure` et les agrégats.
- Valider : les agrégats Gold de l'historique sont égaux à ceux de `stats_vols` (contrôle ajouté à `verifier_pipeline.py`).

> Commits proposés : « Ajoute Delta Lake et le pilote ADLS à l'image de travail », « Construit les couches Bronze, Silver et Gold du lac »

**Jalon B (14 décembre au soir)** : tables Gold disponibles sur ADLS (ou en local en repli).

### Phase 5 : Power BI (15 décembre) · complexité MOYENNE

**T5.1 Connexion** : Power Query avec `AzureStorage.DataLake` + `DeltaLake.Table` par table Gold ; conversion UTC vers Europe/Paris ; relations du modèle en étoile.
**T5.2 Mesures DAX** : Nb vols, Retard moyen, Taux de retard, Écart au direct (même heure).
**T5.3 Pages** : par ordre de priorité, 1. Vue d'ensemble, 2. Aéroports et compagnies, 3. Direct vs historique, 4. Heure de la journée, 5. Liaisons. **Si le temps manque, on s'arrête après la page 3.**
**T5.4** : code M et DAX copiés dans `powerbi/requetes_power_query.md` (le `.pbix` est binaire, illisible en revue).
- Valider : les KPI de la page 1 correspondent aux chiffres de cadrage ; après un passage du flux puis Silver et Gold, **Actualiser** fait apparaître les nouvelles fenêtres.

> Commit proposé : « Ajoute le rapport Power BI et ses requêtes »

### Phase 6 : bonus cloud (16 décembre matin) · complexité FAIBLE

- Action : `docs/comparaison_cloud.md` : pour HDFS, Kafka, Spark, MongoDB, le service équivalent, le prix relevé sur le calculateur officiel (URL + date), une hypothèse d'usage commune, et la comparaison avec le local. Ajouter le coût réel constaté sur ADLS pendant le projet.
- Valider : chaque chiffre a une source et une date.

### Phase 7 : livrables et répétition (16 et 17 décembre) · complexité MOYENNE

- `mon_projet/README.md` à partir du modèle : ordre de lancement exact, une commande par ligne.
- Schéma d'architecture d'une page (5 briques, flux, noms des dossiers, topic, collections, couches du lac).
- Rapport 2 à 4 pages : cas d'usage, architecture, une section par brique avec tableaux et captures (`docs/preuves/`), limites, bonus.
- Vidéo de secours `Demo_Groupe01_SujetB.mp4` (exclue du dépôt par `.gitignore`).
- Répétition chronométrée (10 à 15 minutes) ; chaque membre explique tout le pipeline.
- Valider : un clone frais du dépôt + l'ordre de lancement du README reproduit le pipeline sans intervention.

---

## 5. Dépendances entre phases

```
Phase 0 → Phase 1 → Phase 2 → Jalon A ─┬→ Phase 3 (ML)
                                        ├→ Phase 4 (lac) → Jalon B → Phase 5 (Power BI)
                                        └→ Phase 6 (bonus cloud, en parallèle)
Phases 1 à 6 → Phase 7 (livrables)
T4.1 (provisionnement Azure) peut être lancé dès maintenant, en parallèle.
```

---

## 6. Calendrier

| Date | Contenu | Point de contrôle |
|---|---|---|
| Mer. 9 déc. | Phase 0 + T1.1, T1.2 ; création du compte Azure (T4.1) | environnement vert |
| Jeu. 10 déc. | T1.3 à T1.5 | chiffres batch = cadrage |
| Ven. 11 déc. | Phase 2 | **Jalon A** |
| Sam. 12 déc. | Phase 3 + T4.2 | AUC ; Delta lu et écrit sur ADLS |
| Dim. 13 déc. | T4.3, T4.4 | Bronze + Silver idempotents |
| Lun. 14 déc. | T4.5 | **Jalon B** |
| Mar. 15 déc. | Phase 5 | 3 à 5 pages Power BI |
| Mer. 16 déc. | Phase 6 + schéma + début du rapport | |
| Jeu. 17 déc. | Rapport, vidéo, répétition | livrables complets |
| Ven. 18 déc. | Soutenance | |

---

## 7. Risques

| Risque | Probabilité | Impact | Réponse |
|---|---|---|---|
| Délai de 9 jours dépassé | élevée | élevé | jalons A et B fermes ; coupes prévues : pages Power BI 4 et 5, puis live dans le lac |
| Incompatibilité Delta / `hadoop-azure` / Spark 3.5.3 | moyenne | élevé | branche dédiée, versions épinglées, repli lac local au bout d'une demi-journée |
| Compte Azure non disponible (vérification étudiante, carte) | moyenne | moyen | lancer T4.1 dès aujourd'hui ; repli lac local |
| Doublons MongoDB ou Delta | élevée si non traité | moyen | upsert + index unique, `MERGE`, contrôles de rejeu |
| Collision de `vol_id` entre lancements du producteur | certaine | moyen | clé (`vol_id`, `horodatage`) |
| Clé Azure commitée dans le dépôt public | faible | élevé | `.env` ignoré, SAS à durée limitée, `git diff --cached` relu avant chaque commit |
| Mémoire Docker (code 137) avec Spark + Delta | moyenne | moyen | 6 à 8 Go pour Docker, un seul job Spark à la fois en dehors de la démo |
| Démonstration sans réseau | moyenne | moyen | pipeline imposé 100 % local, `.pbix` en Import déjà actualisé, vidéo |

---

## 8. Critères d'acceptation

- [ ] Briques 1 à 5 conformes à la fiche, rejouables sans doublon
- [ ] Chiffres batch identiques au rapport de cadrage
- [ ] Brique 6 : AUC et explication de l'accuracy
- [ ] Bronze, Silver, Gold en Delta, alimentés par l'historique et le flux, idempotents, rejets tracés
- [ ] Power BI : au moins 3 pages, actualisation montrant le direct
- [ ] Bonus cloud sourcé et daté
- [ ] Aucun secret dans l'historique git
- [ ] Livrables nommés selon la fiche, README avec l'ordre de lancement
