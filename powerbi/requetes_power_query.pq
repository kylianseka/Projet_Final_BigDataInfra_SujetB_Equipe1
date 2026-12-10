// Power BI Desktop : Transformer les données > Nouvelle source > Requête vide > Éditeur avancé.
// Créer d'abord le paramètre CompteStockage (texte), puis la fonction LireGold, puis une requête par table.
// Mode Import : le connecteur ADLS Gen2 ne propose pas DirectQuery.
// Authentification demandée au premier accès : « Clé de compte » ou compte d'organisation (rôle Storage Blob Data Reader).

// ---- Paramètre : CompteStockage (remplacer par le nom réel du compte) ----
"NOM_DU_COMPTE" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]

// ---- Fonction : LireGold ----
// DeltaLake.Table lit le journal _delta_log : seule la dernière version de la table est chargée,
// alors qu'une lecture directe des fichiers Parquet mélangerait les versions écrasées.
// HierarchicalNavigation = true : réglage requis par DeltaLake.Table selon la documentation Microsoft.
(table as text) as table =>
let
    Fichiers = AzureStorage.DataLake(
        "https://" & CompteStockage & ".dfs.core.windows.net/lac/gold/" & table,
        [HierarchicalNavigation = true]
    ),
    Table = DeltaLake.Table(Fichiers)
in
    Table

// ---- Requêtes (une par table, nommées comme la table) ----
// fait_vols
let Source = LireGold("fait_vols") in Source
// fait_fenetres_live
let Source = LireGold("fait_fenetres_live") in Source
// dim_aeroport
let Source = LireGold("dim_aeroport") in Source
// dim_compagnie
let Source = LireGold("dim_compagnie") in Source
// dim_date
let Source = LireGold("dim_date") in Source
// dim_heure
let Source = LireGold("dim_heure") in Source
// agg_liaisons_top5
let Source = LireGold("agg_liaisons_top5") in Source
