# Brique 3 : creation du topic vols_live (3 partitions) et controle de la reception.
# Rejouable : --if-not-exists ne recree pas un topic existant.
# Usage (depuis la racine du projet) : .\mon_projet\brique3_ingestion\creer_topic.ps1
# Publication continue du flux (a lancer APRES le job de streaming, Brique 4) :
#   docker exec labo python /scripts/producteur.py --sujet B
$racine = Resolve-Path "$PSScriptRoot\..\.."
$preuves = Join-Path $racine "docs\preuves"
New-Item -ItemType Directory -Force $preuves | Out-Null
$kafka = "/opt/kafka/bin"

function Invoke-Etape([string]$titre, [string]$conteneur, [string]$commande) {
    Write-Output ""
    Write-Output ">>> $titre"
    Write-Output "`$ $commande"
    docker exec $conteneur bash -c "$commande 2>&1"
    if ($LASTEXITCODE -ne 0) { throw "Echec : $commande" }
}

$sortie = & {
    Invoke-Etape "Creation du topic" "kafka" "$kafka/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic vols_live --partitions 3 --replication-factor 1"
    Invoke-Etape "Description du topic" "kafka" "$kafka/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic vols_live"
    Invoke-Etape "Publication d'un echantillon (10 s)" "labo" "python /scripts/producteur.py --sujet B --duree 10"
    Invoke-Etape "Controle de la reception (5 messages)" "kafka" "$kafka/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic vols_live --from-beginning --max-messages 5 --property print.partition=true --property print.key=true"
}
$sortie
$sortie | Out-File -Encoding utf8 (Join-Path $preuves "brique3_kafka.txt")
