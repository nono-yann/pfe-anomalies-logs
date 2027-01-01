#!/usr/bin/env bash
# Démonstration de bout en bout du pipeline de détection d'anomalies HDFS.
#   bash scripts/demo.sh preparer   # conteneurs + remise à zéro (à lancer avant la démo)
#   bash scripts/demo.sh alertes    # terminal 1 : notificateur
#   bash scripts/demo.sh flux       # terminal 2 : Spark Structured Streaming
#   bash scripts/demo.sh envoyer    # terminal 3 : envoi des logs dans Kafka
#   bash scripts/demo.sh statut     # comptes finaux dans Elasticsearch
set -euo pipefail
RACINE="$(cd "$(dirname "$0")/.." && pwd)"
cd "$RACINE"
dk() { MSYS_NO_PATHCONV=1 docker "$@"; }   # conversion des chemins désactivée pour docker seulement
ES=http://localhost:9200
KB=http://localhost:5601
KT=/opt/kafka/bin/kafka-topics.sh
N_LIGNES=${N_LIGNES:-300000}
PYTHON="$RACINE/.venv/Scripts/python"

attendre() {   # $1 = nom, $2 = URL qui doit répondre sans erreur
  echo -n "Attente de $1 "
  for _ in $(seq 1 60); do
    if curl -sf "$2" > /dev/null; then echo " prêt"; return 0; fi
    echo -n "."; sleep 5
  done
  echo " : délai dépassé (5 min)"; exit 1
}

recreer_topic() {   # $1 = nom, $2 = partitions ; efface les anciens messages
  dk exec kafka "$KT" --bootstrap-server localhost:9092 --delete --if-exists --topic "$1" > /dev/null 2>&1 || true
  for _ in $(seq 1 30); do   # la suppression est asynchrone : on réessaie la création
    if dk exec kafka "$KT" --bootstrap-server localhost:9092 --create --topic "$1" \
         --partitions "$2" --replication-factor 1 > /dev/null 2>&1; then
      echo "Topic $1 : recréé vide ($2 partitions)"; return 0
    fi
    sleep 2
  done
  echo "Topic $1 : impossible de le recréer"; exit 1
}

preparer() {
  (cd docker && docker compose up -d) || true      # Elasticsearch peut être lent au premier démarrage
  attendre Elasticsearch "$ES"
  (cd docker && docker compose up -d)              # relance ce qui attendait Elasticsearch (Kibana)
  attendre Kibana "$KB/api/status"
  recreer_topic logs-hdfs 3
  recreer_topic alertes-hdfs 1
  curl -s -X DELETE "$ES/hdfs-logs,hdfs-jugements?ignore_unavailable=true" > /dev/null
  bash scripts/init_elastic_kibana.sh
  rm -rf results/streaming checkpoints/* results/alertes.jsonl
  echo
  echo "Prêt. Terminal 1 : bash scripts/demo.sh alertes | Terminal 2 : bash scripts/demo.sh flux"
  echo "      Terminal 3 : bash scripts/demo.sh envoyer  | Tableau de bord : $KB/app/dashboards"
}

flux() {
  dk exec -it spark-master spark-submit --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.elasticsearch:elasticsearch-spark-30_2.12:8.13.4 \
    /app/src/streaming/stream_detection.py
}

alertes() { "$PYTHON" src/alerting/notificateur.py; }

envoyer() {
  "$PYTHON" src/streaming/producer.py --fichier data/raw/HDFS.log --topic logs-hdfs --debit 5000 --max "$N_LIGNES"
}

statut() {
  for i in hdfs-logs hdfs-jugements; do
    echo "$i : $(curl -s "$ES/$i/_count" | grep -o '"count":[0-9]*' | cut -d: -f2) documents"
  done
  for c in CRITIQUE A_SURVEILLER; do
    echo "$c : $(curl -s "$ES/hdfs-jugements/_count?q=criticite:$c" | grep -o '"count":[0-9]*' | cut -d: -f2) jugements"
  done
  [ -f results/alertes.jsonl ] && echo "Alertes notifiées : $(wc -l < results/alertes.jsonl)"
  return 0
}

case "${1:-}" in
  preparer|flux|alertes|envoyer|statut) "$1" ;;
  *) echo "Usage : bash scripts/demo.sh {preparer|alertes|flux|envoyer|statut}"; exit 1 ;;
esac