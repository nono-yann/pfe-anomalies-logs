#!/usr/bin/env bash
# Initialise Elasticsearch (index + mappings) et Kibana (fuseau UTC, vues de données).
# Rejouable sans risque. Usage (conteneurs démarrés) : bash scripts/init_elastic_kibana.sh
set -euo pipefail
ES=${ES:-http://localhost:9200}
KB=${KB:-http://localhost:5601}

creer_index() {   # $1 = nom de l'index, $2 = mapping JSON
  if [ "$(curl -s -o /dev/null -w '%{http_code}' "$ES/$1")" = "200" ]; then
    echo "Index $1 : existe déjà"
  else
    curl -s -X PUT "$ES/$1" -H "Content-Type: application/json" -d "$2"; echo
  fi
}

creer_index hdfs-jugements '{"mappings": {"properties": {
  "bloc": {"type": "keyword"}, "session": {"type": "integer"},
  "debut_bloc": {"type": "date"}, "decision": {"type": "date"},
  "n_lignes": {"type": "long"}, "n_warn": {"type": "long"}, "n_alertes": {"type": "long"},
  "score": {"type": "double"}, "anomalie": {"type": "boolean"},
  "premiere_alerte": {"type": "boolean"}, "criticite": {"type": "keyword"}, "id_batch": {"type": "long"}}}}'

creer_index hdfs-logs '{"mappings": {"properties": {
  "t_evenement": {"type": "date"}, "niveau": {"type": "keyword"}, "composant": {"type": "keyword"},
  "contenu": {"type": "text"}, "bloc": {"type": "keyword"},
  "est_warn": {"type": "integer"}, "est_alerte": {"type": "integer"}, "template_id": {"type": "integer"}}}}'

# Kibana : afficher les dates en UTC, comme dans les logs HDFS
curl -s -X POST "$KB/api/kibana/settings" -H "kbn-xsrf: true" -H "Content-Type: application/json" \
  -d '{"changes": {"dateFormat:tz": "UTC"}}' > /dev/null && echo "Kibana : fuseau UTC"

creer_vue() {     # $1 = index (sert aussi d'identifiant), $2 = nom affiché, $3 = champ temps
  curl -s -X POST "$KB/api/data_views/data_view" -H "kbn-xsrf: true" -H "Content-Type: application/json" \
    -d "{\"override\": true, \"data_view\": {\"id\": \"$1\", \"title\": \"$1\", \"name\": \"$2\", \"timeFieldName\": \"$3\"}}" \
    > /dev/null && echo "Vue de données : $2 (temps = $3)"
}
creer_vue hdfs-jugements "Jugements HDFS" decision
creer_vue hdfs-logs "Logs HDFS" t_evenement

# Tableau de bord (exporté depuis Kibana, remplacé s'il existe déjà)
RACINE="$(cd "$(dirname "$0")/.." && pwd)"
curl -s -X POST "$KB/api/saved_objects/_import?overwrite=true" -H "kbn-xsrf: true" \
  --form file=@"$RACINE/kibana/tableau_de_bord.ndjson" > /dev/null \
  && echo "Tableau de bord : Détection d'anomalies HDFS"