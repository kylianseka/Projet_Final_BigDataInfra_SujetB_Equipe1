# Brique 1 : depot de l'historique dans HDFS, verification, copie locale.
# Rejouable : -put -f et -get -f ecrasent sans erreur.
# Usage (depuis la racine du projet) : .\mon_projet\brique1_stockage\commandes_hdfs.ps1
$racine = Resolve-Path "$PSScriptRoot\..\.."
$preuves = Join-Path $racine "docs\preuves"
New-Item -ItemType Directory -Force $preuves | Out-Null

function Invoke-Hdfs([string]$titre, [string]$commande) {
    Write-Output ""
    Write-Output ">>> $titre"
    Write-Output "`$ $commande"
    # stderr fusionne cote bash : hdfs ecrit ses messages d'information sur stderr
    docker exec hadoop bash -c "$commande 2>&1"
    if ($LASTEXITCODE -ne 0) { throw "Echec : $commande" }
}

$sortie = & {
    Invoke-Hdfs "Creation du dossier HDFS" "hdfs dfs -mkdir -p /projet/vols"
    Invoke-Hdfs "Depot du fichier historique" "hdfs dfs -put -f /donnees/vols_historique.csv /projet/vols/"
    Invoke-Hdfs "Verification du depot" "hdfs dfs -ls -h /projet/vols"
    Invoke-Hdfs "Taille exacte en octets" "hdfs dfs -du /projet/vols/vols_historique.csv"
    Invoke-Hdfs "Blocs et replication" "hdfs fsck /projet/vols/vols_historique.csv -files -blocks -locations"
    Invoke-Hdfs "Copie locale pour Spark" "mkdir -p /donnees/copie_locale && hdfs dfs -get -f /projet/vols/vols_historique.csv /donnees/copie_locale/"
    Invoke-Hdfs "Controle de la copie locale" "wc -l /donnees/copie_locale/vols_historique.csv && cmp /donnees/vols_historique.csv /donnees/copie_locale/vols_historique.csv && echo 'copie identique a l original'"
}
$sortie
$sortie | Out-File -Encoding utf8 (Join-Path $preuves "brique1_hdfs.txt")
