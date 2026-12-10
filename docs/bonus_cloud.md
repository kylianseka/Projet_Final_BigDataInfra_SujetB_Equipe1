# Bonus cloud : que coûterait le pipeline sur Azure ?

Prix relevés le **10 décembre 2026** via l'API officielle des tarifs Azure (`https://prices.azure.com/api/retail/prices`, région `francecentral`, devise EUR, prix catalogue à l'usage, hors taxes et hors remises). Un mois compte 730 heures.

## Équivalents managés

| Brique locale (Docker) | Service Azure | Tarif catalogue (France Central) |
|---|---|---|
| HDFS + lac Delta | Azure Data Lake Storage Gen2, Hot LRS, espace de noms hiérarchique | 0,0173 €/Go/mois (jusqu'à 50 To) ; écritures 0,0702 € les 10 000 ; lectures 0,0055 € les 10 000 |
| Kafka (topic `vols_live`) | Event Hubs Standard (point de terminaison compatible Kafka) | 0,0273 €/h par unité de débit (TU, 1 Mo/s en entrée) ; 0,0255 € par million d'événements. L'API liste aussi un compteur « Standard Kafka Endpoint » à 0,0820 €/h |
| Spark batch et streaming | Azure Databricks Premium, Jobs Compute, sur VM D4s v5 (4 vCPU, 16 Go) | 0,2735 €/DBU-h + VM Linux 0,2042 €/h (Spot : 0,0377 €/h) |
| MongoDB | Azure DocumentDB (ex Cosmos DB for MongoDB vCore), B1MS | 0,0219 €/h ; stockage 0,1212 €/Go/mois ; une offre gratuite de 32 Go existe |
| Power BI Desktop | Power BI Desktop (gratuit) ; partage : Power BI Pro | 14 $ par utilisateur et par mois (prix catalogue US depuis le 1er avril 2025) |

## Volumes du projet

- Lac : quelques Mo (historique de 891 Ko, Bronze, Silver et Gold compris) : moins de 1 Go.
- Flux : environ 10 messages/s, soit 26,3 millions de messages par mois en continu, très en dessous d'1 TU (1 Mo/s).
- Batch : un recalcul Silver et Gold de moins de 5 minutes par jour.

## Deux scénarios mensuels

| Poste | A. Flux 24 h/24 | B. Démo (flux 1 h par jour ouvré, 22 jours) |
|---|---:|---:|
| ADLS Gen2 (1 Go + opérations, estimation haute) | < 1 € | < 1 € |
| Event Hubs Standard, 1 TU 24 h/24 (facturé à l'heure tant que l'espace de noms existe) | 19,93 € | 19,93 € |
| Événements Event Hubs | 0,67 € | 0,02 € |
| Compteur « Kafka Endpoint », s'il s'applique | + 59,86 € | + 59,86 € |
| Databricks : VM D4s v5 (*) | 149,07 € | 4,49 € |
| Databricks : DBU, hypothèse 1 DBU/h (*) | 199,66 € | 6,02 € |
| DocumentDB B1MS 24 h/24 + 32 Go | 19,87 € | 19,87 € (0 € avec l'offre gratuite) |
| **Total** | **environ 390 € à 450 €** | **environ 51 € à 111 €** |

(*) Le nombre de DBU consommés par heure dépend du type de VM ; 1 DBU/h pour une D4s v5 est une hypothèse à vérifier dans la calculatrice Azure. Le batch quotidien (5 min par jour) ajoute moins de 1 € dans les deux scénarios.

La fourchette vient du compteur « Standard Kafka Endpoint » : l'API le publie, mais nous n'avons pas trouvé de source officielle qui précise s'il s'ajoute à l'unité de débit. Il faut le vérifier sur la page de tarifs Event Hubs avant de budgéter.

## Lecture

- **Le stockage est négligeable** (moins de 1 €). Ce qui coûte, c'est le **calcul qui tourne en continu** : Spark Structured Streaming représente à lui seul près de 90 % du scénario A.
- **Les services facturés à l'heure de présence** (Event Hubs, DocumentDB) coûtent la même chose dans les deux scénarios : pour une démo, il faut les créer avant et les supprimer après, ou utiliser l'offre gratuite de DocumentDB.
- **Leviers** : VM Spot pour le streaming (0,0377 €/h au lieu de 0,2042 €/h, mais la VM peut être reprise à tout moment), déclenchement du streaming en mode `availableNow` toutes les N minutes au lieu d'un cluster permanent, Event Hubs Basic (0,0137 €/h) si l'on renonce au protocole Kafka.
- **Pour le projet**, le scénario retenu est hybride : tout le calcul reste dans Docker (0 €) et seul le lac est sur ADLS Gen2 (quelques centimes par mois), lu par Power BI Desktop (gratuit). Le crédit Azure for Students couvre largement ce besoin.

## Sources

- API des tarifs Azure, consultée le 10/12/2026 : https://prices.azure.com/api/retail/prices (filtres : `armRegionName eq 'francecentral'` et nom du service ; dates d'effet des prix entre 2014 et 2026, selon le compteur)
- Tarifs ADLS Gen2 : https://azure.microsoft.com/pricing/details/storage/data-lake/
- Tarifs Event Hubs : https://azure.microsoft.com/pricing/details/event-hubs/
- Tarifs Azure Databricks : https://azure.microsoft.com/pricing/details/databricks/
- Tarifs Azure DocumentDB : https://azure.microsoft.com/pricing/details/documentdb/
- Offre gratuite DocumentDB : https://learn.microsoft.com/azure/cosmos-db/mongodb/vcore/free-tier
- Tarifs Power BI, consultés le 10/12/2026 : https://www.microsoft.com/power-platform/products/power-bi/pricing
