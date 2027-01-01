# Guide technique — Détection d'anomalies dans les logs HDFS en temps réel

Ce document permet à une personne qui reprend le projet de l'installer, de le lancer, de le comprendre
et de reproduire nos résultats, sans notre aide.

---

## 1. Vue d'ensemble et architecture

*À quoi sert le projet, de quoi il est fait et par où passent les données, du log brut à l'alerte.*

### But du projet

Un cluster HDFS produit des millions de lignes de logs par jour : aucun opérateur ne peut les lire.
Ce projet lit ces logs en continu, repère automatiquement les blocs de données au comportement anormal,
leur attribue un niveau de gravité, les affiche dans un tableau de bord et prévient l'opérateur par une alerte.
Il s'adresse aux équipes d'exploitation (supervision, astreinte) qui doivent réagir vite à un incident.

### Composants

| Composant | Rôle | Technologie |
|---|---|---|
| Producteur | Rejoue les lignes de `HDFS.log` à un débit réglable ; la clé Kafka est l'identifiant du bloc | Python, confluent-kafka 2.16 |
| Transport | Tampon entre la production des logs et leur traitement | Apache Kafka 3.7.0 (mode KRaft) |
| Traitement | Découpe chaque ligne, repère les WARN et les exceptions, reconnaît le type de message | Spark Structured Streaming 3.5.3, Drain3 0.9.11 |
| Détection | Suit chaque bloc, le juge après 5 minutes de silence, calcule un score et une criticité | PySpark `applyInPandasWithState`, scikit-learn 1.5.2 (Isolation Forest) |
| Stockage | Conserve les lignes enrichies et les jugements | Elasticsearch 8.13.4 |
| Visualisation | Tableau de bord de 6 panneaux | Kibana 8.13.4 |
| Alertes | Prévient l'opérateur quand la gravité d'un bloc augmente | Topic Kafka `alertes-hdfs`, notificateur Python |

Tous les services tournent dans des conteneurs Docker (`docker/docker-compose.yml`).

### Chemin des données

```
HDFS.log ─► producteur ─► Kafka (topic logs-hdfs, 3 partitions, clé = bloc)
                              │
                              ▼
                  Spark Structured Streaming
                  ├─ flux 1 : découpage + Drain3 ────────────────► Elasticsearch (hdfs-logs)
                  └─ flux 2 : état par bloc, session close
                              après 5 min de silence,
                              Isolation Forest + criticité ──────► Elasticsearch (hdfs-jugements) ─► Kibana
                                                  │
                                    niveau qui monte
                                                  ▼
                              Kafka (topic alertes-hdfs) ─► notificateur (console, alertes.jsonl, webhook)
```

### Choix techniques justifiés

| Choix | Justification | Expérience |
|---|---|---|
| Sessions d'inactivité par bloc plutôt que fenêtres de temps fixes | fenêtres fixes : PR-AUC au plus 0,25 ; sessions de 5 min : F1 0,91 | E9, E10 |
| Trois indicateurs cumulés par bloc (lignes, WARN, exceptions) | suffisent pour un F1 de 0,94 au niveau du bloc, sans modèle de séquence | E7 |
| Criticité fondée sur les signaux d'erreur, et non sur le score | alertes avec WARN ou exception : précision 1,000 ; un score élevé n'est pas plus fiable | E12 |
| Notification seulement quand le niveau monte | évite de répéter la même alerte (363 anomalies, 362 notifications) | E13 |

---

## 2. Prérequis

*Ce qu'il faut avoir sur sa machine avant de commencer.*

| Élément | Version ou valeur |
|---|---|
| Système | Windows 10/11 avec WSL2 (testé), ou Linux |
| Mémoire | 16 Go sur la machine, dont 8 Go alloués à Docker |
| Disque | au moins 30 Go libres |
| Docker | Docker Desktop avec Docker Compose v2 |
| Terminal | Git Bash sous Windows |
| Python (poste) | 3.11 ou plus, dans un environnement virtuel `.venv` |
| Navigateur | traduction automatique **désactivée** pour `localhost` (elle casse l'affichage de Kibana) |

Sous Windows, limiter la mémoire de WSL2 dans `C:\Users\<nom>\.wslconfig` :

```ini
[wsl2]
memory=8GB
swap=2GB
```

Puis, dans PowerShell : `wsl --shutdown`, et relancer Docker Desktop.

---

## 3. Installation

*Les commandes, dans l'ordre, pour passer d'une machine neuve à un environnement prêt.*

### 3.1 Code, environnement Python et conteneurs

```bash
git clone https://github.com/nono-yann/pfe-anomalies-logs.git
cd pfe-anomalies-logs
cp docker/.env.example docker/.env            # ports des services (fichier non versionné)

python -m venv .venv
source .venv/Scripts/activate                  # sous Linux : source .venv/bin/activate
pip install -r requirements.txt

cd docker && docker compose up -d --build && cd ..   # construit l'image Spark du projet
```

### 3.2 Données

Télécharger le jeu HDFS_v1 en suivant `data/README.md`. Le fichier `data/raw/HDFS.log` (11 175 629 lignes)
et les étiquettes `data/raw/preprocessed/anomaly_label.csv` doivent être présents. Les dossiers `data/` et `models/` ne sont pas versionnés.

### 3.3 Artefacts à construire une seule fois

| Ordre | Commande | Produit |
|---|---|---|
| 1 | `python src/parsing/parse_drain3.py data/raw/HDFS.log` | `models/drain3_state.bin`, `data/processed/HDFS_structured.csv`, `HDFS_templates.csv` (≈ 3 min 30) |drain3_state.bin`, `data/processed/HDFS_structured.csv`, `HDFS_templates.csv` |
| 2 | `python src/features/build_features.py` | `data/processed/features_blocs.parquet` |
| 3 | `MSYS_NO_PATHCONV=1 docker exec -it -w /app/src/detection spark-master python3 exporter_modele_sessions.py` | `models/iforest_sessions_5min.joblib` |

⚠️ Sans argument, `parse_drain3.py` ne traite qu'un échantillon de 100 000 lignes et **écrase**
`models/drain3_state.bin` avec un état incomplet : toujours lui passer `data/raw/HDFS.log` avant d'utiliser le streaming.

L'étape 3 s'exécute dans le conteneur Spark : le modèle doit être enregistré avec la même version de
scikit-learn que celle qui le chargera (1.5.2). Elle remesure le F1 sur la période de test : on doit retrouver 0,908.

---

## 4. Utilisation : lancer la démonstration

*Comment démarrer le pipeline, envoyer les logs et observer les résultats.*

```bash
bash scripts/demo.sh preparer   # démarre les conteneurs, attend qu'ils soient prêts, remet tout à zéro
```

Puis, dans trois terminaux :

| Terminal | Commande | Rôle |
|---|---|---|
| 1 | `bash scripts/demo.sh alertes` | notificateur |
| 2 | `bash scripts/demo.sh flux` | Spark ; attendre `=== Jugements, batch 0` avant de continuer |
| 3 | `bash scripts/demo.sh envoyer` | envoi de 300 000 lignes dans Kafka |

Tableau de bord (période des logs, rafraîchi toutes les 10 secondes) :

```
http://localhost:5601/app/dashboards#/view/17afd861-f3e5-4e95-8b33-78faf9564a84?_g=(refreshInterval:(pause:!f,value:10000),time:(from:'2008-11-09T20:30:00.000Z',to:'2008-11-09T21:20:00.000Z'))
```

Les premières alertes arrivent environ 1 min 30 après le début de l'envoi ; le traitement complet dure
environ 5 minutes. Arrêter Spark (Ctrl + C) après `=== Jugements, batch 15`, puis le notificateur, puis :

```bash
bash scripts/demo.sh statut
```

Résultats attendus : 300 000 lignes, 21 181 jugements (177 CRITIQUE, 186 À SURVEILLER), 362 alertes.

`preparer` recrée les topics Kafka et les index : sans cela, un second envoi doublerait les lignes de chaque
bloc et fausserait les jugements.

---

## 5. Configuration

*Les paramètres que l'on peut modifier, et leur effet.*

Dans `src/streaming/stream_detection.py` :

| Paramètre | Valeur | Effet |
|---|---|---|
| `TOPIC` | `logs-hdfs` | topic lu par Spark |
| `maxOffsetsPerTrigger` | 20 000 | nombre maximal de messages par micro-batch |
| `trigger(processingTime)` | 10 s | fréquence des micro-batchs |
| `withWatermark` | 1 min | tolérance aux lignes en retard |
| `RETENTION_S` | 24 h | durée après laquelle un bloc silencieux est oublié |
| `spark.sql.shuffle.partitions` | 4 | parallélisme adapté à 2 cœurs |

Dans le modèle exporté (`models/iforest_sessions_5min.joblib`) : délai d'inactivité de 300 s et seuil de 0,5785.

Ports (fichier `docker/.env`) : Kafka 9092 (poste) et 29092 (réseau Docker), Elasticsearch 9200, Kibana 5601,
Spark 7077, interface Spark 8080, interface de l'application 4040.

Nombre de lignes envoyées : `N_LIGNES=100000 bash scripts/demo.sh envoyer`.
Webhook d'alerte (Slack, Discord, Teams) : `ALERTE_WEBHOOK="https://..." bash scripts/demo.sh alertes`.

---

## 6. Données produites

*Ce que le pipeline écrit, et ce que signifie chaque champ.*

**Index `hdfs-jugements`** : un document par jugement de session (identifiant `bloc-session`).
`bloc`, `session`, `debut_bloc`, `decision` (date du jugement, en temps des logs), `n_lignes`, `n_warn`,
`n_alertes` (cumuls depuis le début du bloc), `score`, `anomalie`, `premiere_alerte`, `criticite`, `id_batch`.

**Index `hdfs-logs`** : une ligne de log (identifiant `partition-offset`).
`t_evenement`, `niveau`, `composant`, `contenu`, `bloc`, `est_warn`, `est_alerte`, `template_id`.

**Topic `alertes-hdfs`** : clé = bloc, valeur JSON
`{"bloc", "criticite", "session", "decision", "n_lignes", "n_warn", "n_alertes", "score"}`.

**Fichiers** : `results/streaming/jugements/` (Parquet, pour E11), `results/alertes.jsonl` (alertes reçues).

Les identifiants fixes rendent l'écriture idempotente : un micro-batch rejoué après une panne remplace ses
documents au lieu de les dupliquer.

---

## 7. Reproduire les expériences

*Comment relancer chaque expérience du journal (`results/JOURNAL.md`) et retrouver les mêmes chiffres.*

| Exp. | Script | Lancement |
|---|---|---|
| E1, E2 | `baseline_iforest.py`, `experiences_iforest.py` | poste |
| E4 | `parse_drain3.py` | poste |
| E5 à E8 | `build_features.py`, `iforest_features.py`, `ablation_indicateurs.py` | poste |
| E9 | `build_window_features.py`, `iforest_fenetres.py` | poste |
| E10 | `iforest_sessions.py` | poste |
| E11 | `comparer_streaming_batch.py`, après une exécution du flux | conteneur Spark |
| E12 | `criticite_e12.py` | conteneur Spark |
| E13 | démonstration complète (section 4) | poste et conteneurs |

Poste : `python src/<dossier>/<script>.py`.
Conteneur : `MSYS_NO_PATHCONV=1 docker exec -it -w /app/src/detection spark-master python3 <script>.py`.
Graine aléatoire fixée à 42, découpage chronologique des blocs 60/20/20, seuil choisi sur la validation.

---

## 8. Dépannage

*Les problèmes rencontrés pendant le projet, leur cause et leur solution.*

| Symptôme | Cause | Solution |
|---|---|---|
| `container elasticsearch is unhealthy` | Elasticsearch lent au premier démarrage | relancer `docker compose up -d`, ou `bash scripts/demo.sh preparer` qui attend |
| Spark ne produit plus aucun batch | topic vide : Kafka efface les messages après 7 jours | `bash scripts/demo.sh preparer`, puis `envoyer` |
| Chemins `/opt/...` transformés en chemins Windows | conversion de chemins de Git Bash | préfixer la commande `docker` par `MSYS_NO_PATHCONV=1`, jamais en `export` global (cela casse `curl`) |
| `$'\r': command not found` dans un script | fins de ligne Windows | `.gitattributes` force `*.sh` en LF ; sinon `sed -i 's/\r$//' script.sh` |
| Page Kibana blanche, erreur `insertBefore`, libellés ou données traduits | traduction automatique du navigateur | désactiver la traduction (`edge://settings/languages`), puis Ctrl + Maj + R |
| Champ nouveau absent dans Kibana | liste des champs de la vue de données en cache | Stack Management → Data Views → Refresh |
| Scores différents ou modèle illisible | versions de scikit-learn différentes | exporter le modèle dans le conteneur (section 3.3) |
| Accents cassés dans le terminal | encodage | `export PYTHONUTF8=1` |
| `Py4JNetworkError` au Ctrl + C | interruption normale de Spark | sans conséquence |
| Conteneurs qui plantent en écriture | disque plein | libérer de l'espace ; `docker builder prune -f` |

---

## 9. Limites connues et pistes d'amélioration

*Ce qui n'est pas terminé ou pas prêt pour la production, et ce qu'il faudrait faire ensuite.*

- Sécurité d'Elasticsearch désactivée en développement : à activer (authentification, TLS) en production.
- Adresses IP conservées dans l'index des lignes : à pseudonymiser en production (RGPD).
- Évaluation du flux réalisée sur la période d'entraînement ; évaluation sur la période de test à faire.
- Évaluation limitée au jeu HDFS ; généralisation à tester sur un autre jeu (BGL).
- Les deux flux Spark relisent chacun les données : un flux unique écrivant aux deux endroits réduirait le coût.
- Les dernières sessions d'un flux qui s'arrête ne sont jamais jugées (le watermark n'avance plus).
- Dans Kibana, CRITIQUE est affiché en bleu et À SURVEILLER en vert : couleurs à corriger (rouge, orange).