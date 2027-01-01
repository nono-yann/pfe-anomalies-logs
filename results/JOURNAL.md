# Journal des expériences

Toutes les expériences sont reproductibles : graine aléatoire fixée à 42, découpage **chronologique** des blocs
(ordre d'apparition dans les logs). Les scripts sont dans `src/`, les résultats bruts dans `results/*.json`.

Jeu de données : HDFS_v1 (Loghub) - 11 175 629 lignes, 575 061 blocs, 16 838 anomalies (2,93 %).

---

## E1 - Baseline Isolation Forest sur la matrice Loghub (01/12/2026)

- **Script** : `src/detection/baseline_iforest.py` - **Résultats** : `results/baseline_iforest.json`
- **Données** : `Event_occurrence_matrix.csv` (29 événements par bloc)
- **Protocole** : 80 % premiers blocs en entraînement (460 048 blocs, 3,30 % d'anomalies), 20 % suivants en test
  (115 013 blocs, 1,46 % d'anomalies). Étiquettes non utilisées pour l'entraînement.

| Seuil | Précision | Rappel | F1 | Taux FP | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|
| auto | 0,364 | 0,914 | 0,521 | 2,4 % | 0,943 | 0,766 |
| contamination = part observée | 0,308 | 0,708 | 0,429 | 2,4 % | 0,943 | 0,766 |

- Matrice de confusion (auto) : 1 534 VP, 2 676 FP, 145 FN, 110 658 VN.
- Entraînement : 0,75 s. Latence : 0,0035 ms par bloc (environ 285 000 blocs/s).

**Lecture** : le modèle classe bien les anomalies (ROC-AUC 0,94) mais génère trop de fausses alertes.
Les deux réglages ont les mêmes arbres : seul le seuil change. Relever le seuil retire 345 vraies anomalies pour
seulement 3 fausses alertes : les scores les plus extrêmes sont surtout des blocs normaux inhabituels.
La part d'anomalies baisse dans le temps (3,30 % → 1,46 %) : dérive que seul le découpage chronologique révèle.

---

## E2 - Transformation logarithmique et seuil de validation (01/12/2026)

- **Script** : `src/detection/experiences_iforest.py` - **Résultats** : `results/experiences_iforest.json`
- **Protocole** : 60 % entraînement (3,23 % d'anomalies) / 20 % validation (3,48 %) / 20 % test (1,46 %).

| Configuration | Précision | Rappel | F1 | Taux FP | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|
| brut + seuil auto | 0,364 | 0,914 | 0,521 | 2,4 % | 0,943 | 0,764 |
| brut + seuil validation | 0,352 | 0,865 | 0,500 | 2,4 % | 0,943 | 0,764 |
| log + seuil auto | 0,022 | 0,914 | 0,043 | 60,4 % | 0,942 | 0,746 |
| log + seuil validation | 0,352 | 0,865 | 0,500 | 2,4 % | 0,942 | 0,746 |

**Lecture** : le logarithme n'améliore pas le classement (hypothèse rejetée). Le seuil par défaut s'effondre dès que
l'échelle des données change : il faut le choisir sur une validation. Le seuil de validation ne gagne rien ici, car
la validation (3,48 %) est plus « agitée » que le test (1,46 %).

---

## E3 - Profils distincts de la matrice Loghub (01/12/2026)

- 575 061 blocs, mais seulement **589 profils** de comptage différents.
- **9 profils mixtes** (normaux et anormaux à la fois) : 550 blocs, dont 319 anomalies et 231 normaux.
- Seules **1,9 %** des anomalies sont indiscernables par comptage.

**Lecture** : la représentation par comptage n'est **pas** le facteur limitant (une première hypothèse en ce sens a été
rejetée). La limite vient du principe d'Isolation Forest (« rare = anormal ») : de nombreux blocs normaux ont des
profils rares.

---

## E4 - Parsing avec Drain3 (01/12/2026)

- **Script** : `src/parsing/parse_drain3.py`
- **Réglages** : similarité 0,4, profondeur 4, masquage des blocs, adresses IP et nombres.

| Jeu | Lignes | Non reconnues | Templates | Vitesse |
|---|---|---|---|---|
| Échantillon | 100 000 | 0 % | 20 | 54 824 lignes/s |
| Complet | 11 175 629 | 0 % | 45 (référence Loghub : 29) | 53 923 lignes/s |
| Complet + marqueur d'alerte | 11 175 629 | 0 % | 45 | 34 906 lignes/s |

**Limites observées** :
- découpage plus fin que la référence (exceptions séparées par type, messages à 1 ou 2 destinations) ;
- **fusion abusive** : `PacketResponder <NUM> for block <BLK> <*>` regroupe 1 706 679 « terminating » et
  49 « Interrupted. ». Ces 49 lignes concernent **46 blocs, tous anormaux (100 %)** : un signal d'anomalie parfait est
  noyé dans un template normal. Cause : Drain ne sépare pas deux messages qui ne diffèrent que d'un mot (similarité 5/6).
- **Correctif** : marqueur `alerte` par ligne (mots exception, interrupted, timeout...) : 365 570 lignes marquées.
  Coût : la vitesse passe de 53 923 à 34 906 lignes/s.

---

## E5 - Features par bloc à partir de notre parsing (02/12/2026)

- **Script** : `src/features/build_features.py` - **Sortie** : `data/processed/features_blocs.parquet`
- 575 061 blocs, 0 sans étiquette, 16 838 anomalies (2,93 %) : **identique à Loghub**.
- Features : 45 templates, `n_lignes`, `n_warn`, `n_alertes`. 136 761 blocs ont au moins une alerte (23,8 %).
- Durée : 49 s pour 11 millions de lignes (lecture par paquets d'un million).

---

## E6 - Isolation Forest sur nos features (02/12/2026)

- **Script** : `src/detection/iforest_features.py` - **Résultats** : `results/iforest_features_drain3.json`
- **Protocole** : identique à E1 (80/20, seuil auto). Part d'anomalies en test : 1,46 % pour toutes les configurations.

| Features | Nb | Profils | Précision | Rappel | F1 | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|---|
| Loghub (référence) | 29 | 589 | 0,364 | 0,914 | 0,521 | 0,943 | 0,766 |
| Drain3 : templates | 45 | 597 | 0,364 | 0,913 | 0,521 | 0,943 | 0,759 |
| Drain3 : templates + indicateurs | 48 | 597 | 0,352 | 0,865 | 0,500 | 0,943 | 0,697 |
| Drain3 : indicateurs seuls | 3 | 281 | 0,385 | 0,947 | 0,547 | 0,966 | 0,890 |

**Lecture** :
- notre parsing remplace celui de Loghub **sans perte** : le pipeline maison est validé ;
- 3 indicateurs simples classent mieux les anomalies que 45 templates (PR-AUC 0,89 contre 0,76) ;
- mélanger templates et indicateurs **dilue** le signal (Isolation Forest choisit ses colonnes au hasard).

---

## E7 - Ablation des indicateurs avec seuil de validation (02/12/2026)

- **Script** : `src/detection/ablation_indicateurs.py` - **Résultats** : `results/ablation_indicateurs.json`
- **Protocole** : 60/20/20, seuil maximisant le F1 sur la validation, puis appliqué au test.

| Features | F1 seuil auto | Précision | Rappel | F1 seuil validation | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|
| n_lignes | 0,038 | 0,352 | 0,704 | 0,470 | 0,826 | 0,651 |
| n_warn | 0,386 | 1,000 | 0,248 | 0,398 | 0,624 | 0,259 |
| n_alertes | 0,652 | 1,000 | 0,489 | 0,657 | 0,745 | 0,496 |
| **n_lignes + n_warn** | 0,044 | **0,997** | **0,890** | **0,941** | 0,964 | 0,907 |
| n_lignes + n_alertes | 0,042 | 0,996 | 0,796 | 0,885 | 0,936 | 0,833 |
| n_warn + n_alertes | 0,737 | 1,000 | 0,588 | 0,741 | 0,794 | 0,595 |
| les 3 indicateurs | 0,546 | 0,997 | 0,855 | 0,921 | 0,964 | 0,887 |
| templates (45) | 0,521 | 0,352 | 0,866 | 0,501 | 0,943 | 0,762 |

**Lecture** : avec deux indicateurs et un seuil calibré, F1 = 0,94 : **objectif O3 (F1 ≥ 0,75) atteint**.
`n_lignes` repère la plupart des anomalies (signal fréquent mais imprécis), `n_warn` lève l'ambiguïté (signal sûr mais
rare). Le seuil auto est inutilisable sur ces features.

---

## E8 - Vérification : un WARN signifie-t-il une anomalie ? (02/12/2026)

| | Anomalie | Normal |
|---|---|---|
| Au moins un WARN | 8 120 | 126 120 |
| Aucun WARN | 8 718 | 432 103 |

**Lecture** : **non**. 126 120 blocs normaux contiennent au moins un WARN. C'est un **nombre élevé** de WARN, combiné à
un nombre de lignes inhabituel, qui signale une anomalie (une première interprétation erronée a été corrigée).

---

## E9 - Détection par fenêtres de temps fixes : option B (02/12/2026)

- **Scripts** : `src/features/build_window_features.py`, `src/detection/iforest_fenetres.py`
- **Résultats** : `results/iforest_fenetres_<taille>.json`
- **Principe** : features (n_lignes, n_warn, n_alertes) calculées par couple (bloc, fenêtre), sur le temps écrit dans
  les logs. Un bloc est signalé dès qu'une de ses fenêtres dépasse le seuil. Découpage des blocs 60/20/20, seuil choisi
  sur la validation. Délai = de la première fenêtre du bloc à la fin de la fenêtre qui déclenche l'alerte.
- Fenêtres de 60 s : 2 893 324 couples (bloc, fenêtre), 5 fenêtres par bloc en moyenne (médiane 4, max 21).

| Fenêtre | Features | Précision | Rappel | F1 | ROC-AUC | PR-AUC | Délai médian |
|---|---|---|---|---|---|---|---|
| 60 s | n_lignes + n_warn | 0,120 | 0,147 | 0,132 | 0,338 | 0,126 | 2 min |
| 60 s | 3 indicateurs | 0,205 | 0,588 | 0,304 | 0,660 | 0,146 | 1 min |
| 5 min | n_lignes + n_warn | 0,174 | 0,268 | 0,211 | 0,860 | 0,117 | 5 min |
| 5 min | 3 indicateurs | 0,170 | 0,270 | 0,209 | 0,879 | 0,124 | 5 min |
| 30 min | n_lignes + n_warn | 0,189 | 0,960 | 0,315 | 0,949 | 0,178 | 30 min |
| 30 min | 3 indicateurs | 0,189 | 0,961 | 0,315 | 0,956 | 0,195 | 30 min |
| 1 h | n_lignes + n_warn | 0,796 | 0,149 | 0,251 | 0,956 | 0,253 | 1 h |
| 1 h | 3 indicateurs | 0,598 | 0,057 | 0,103 | 0,957 | 0,198 | 1 h |

**Vérification : nombre total de lignes par bloc**

| | Min | 25 % | Médiane | 75 % | Écart-type |
|---|---|---|---|---|---|
| Normaux | 13 | 19 | 19 | 20 | 4,8 |
| Anomalies | 2 | 4 | 20 | 26 | 12,4 |

**Lecture** : échec de l'approche par fenêtres fixes sur HDFS. Un bloc normal a une signature très régulière sur
l'ensemble de son cycle de vie (19 à 20 lignes) : c'est le signal le plus fort du jeu de données. Une fenêtre de temps
ne voit qu'un morceau de ce cycle, qui ressemble à un bloc interrompu. La ROC-AUC remonte avec la taille de fenêtre,
mais la PR-AUC reste au plus à 0,25 (contre 0,91 sur le bloc entier) : même une heure ne suffit pas, car le cycle de
vie d'un bloc s'étale parfois sur plusieurs heures (suppression tardive). Le seuil choisi sur la validation se
transpose mal au test pour les grandes fenêtres. Avec 60 s, la ROC-AUC de 0,34 (pire que le hasard) indique un
classement inversé : les blocs normaux ont plus de fenêtres, donc plus de chances qu'une d'elles paraisse anormale.

---

## E10 - Détection par sessions d'inactivité : option A (02/12/2026)

- **Script** : `src/detection/iforest_sessions.py` - **Résultats** : `results/iforest_sessions.json`
- **Principe** : les lignes de chaque bloc sont rejouées dans l'ordre du temps. Quand le bloc ne reçoit plus de ligne
  pendant X, il est jugé sur le CUMUL de ses indicateurs depuis le début, X après sa dernière ligne. Il est rejugé si
  d'autres lignes arrivent plus tard. Bloc signalé dès qu'un jugement dépasse le seuil. Découpage 60/20/20, seuil
  choisi sur la validation.
- **Contrôle** : avec un délai illimité (un seul jugement, à la fin du bloc), F1 = 0,9395, contre 0,9405 en E7 :
  la simulation est validée.

| Délai X | Sessions par bloc | Blocs en 1 session | Features | Précision | Rappel | F1 | ROC-AUC | PR-AUC | Délai médian | Délai 90 % |
|---|---|---|---|---|---|---|---|---|---|---|
| 5 min | 2,56 | 20,6 % | n_lignes + n_warn | 0,812 | 0,939 | 0,871 | 0,999 | 0,951 | 5,1 min | 47,5 min |
| 5 min | 2,56 | 20,6 % | 3 indicateurs | 0,983 | 0,844 | 0,908 | 0,999 | 0,952 | 5,1 min | 78,4 min |
| 30 min | 2,30 | 29,6 % | n_lignes + n_warn | 0,814 | 0,938 | 0,872 | 0,998 | 0,952 | 30,1 min | 72,5 min |
| 30 min | 2,30 | 29,6 % | 3 indicateurs | 0,983 | 0,939 | 0,960 | 1,000 | 0,980 | 30,1 min | 103,7 min |
| 1 h | 2,11 | 39,3 % | n_lignes + n_warn | 0,985 | 0,938 | 0,961 | 0,998 | 0,971 | 60,1 min | 134,2 min |
| 1 h | 2,11 | 39,3 % | 3 indicateurs | 0,816 | 0,942 | 0,874 | 0,998 | 0,924 | 60,1 min | 133,8 min |
| 3 h | 1,51 | 58,6 % | n_lignes + n_warn | 0,985 | 0,938 | 0,961 | 0,998 | 0,975 | 180,1 min | 254,3 min |
| 3 h | 1,51 | 58,6 % | 3 indicateurs | 0,985 | 0,941 | 0,963 | 0,998 | 0,979 | 180,1 min | 254,3 min |
| illimité | 1,00 | 100 % | n_lignes + n_warn | 0,997 | 0,889 | 0,940 | 0,964 | 0,911 | (non réaliste) | |
| illimité | 1,00 | 100 % | 3 indicateurs | 0,996 | 0,855 | 0,920 | 0,964 | 0,891 | (non réaliste) | |

**Lecture** : l'option A surpasse nettement l'option B (PR-AUC 0,95 avec 5 minutes d'inactivité, contre 0,25 au mieux
pour B), et fait même mieux que le jugement du bloc entier (PR-AUC 0,95 à 0,98 contre 0,91). Explication : une session
se termine quand le bloc se tait, donc aux frontières naturelles de son cycle de vie (création et réplication, puis
suppression plus tard). Chaque phase a une signature régulière pour un bloc normal, et le cumul ajoute les phases une à
une. La segmentation par inactivité respecte la structure des événements, la segmentation par horloge la détruit.

**Décision d'architecture** : option A pour le MVP, avec un délai d'inactivité de 5 minutes et 3 indicateurs
(F1 = 0,91, précision 0,98, alerte médiane en 5 minutes). Le délai X reste un paramètre réglable : 30 minutes donnent
F1 = 0,96, avec une alerte plus tardive. Une alerte rapide par fenêtre sur les signaux de présence (WARN, exceptions)
reste une amélioration possible pour réduire le délai.

---

## E11 - Conformité du streaming au batch (02/12/2026)

- **Scripts** : `src/streaming/stream_detection.py` (pipeline Kafka -> Spark Structured Streaming),
  `src/detection/exporter_modele_sessions.py` (export du modèle), `src/detection/comparer_streaming_batch.py`
- **Résultats** : `results/modele_streaming.json`, `results/e11_streaming_vs_batch.json`
- **Modèle exporté** : celui de E10 (sessions de 5 min, n_lignes + n_warn + n_alertes cumulés, seuil 0,5785),
  réentraîné DANS l'image Spark (scikit-learn 1.5.2, contre 1.9.1 sur le PC) pour éviter toute incompatibilité de
  sérialisation. Test reproduit à l'identique : précision 0,983, rappel 0,844, F1 0,908, PR-AUC 0,952.
- **Pipeline** : 300 000 premières lignes de HDFS.log -> topic `logs-hdfs` (3 partitions, clé = bloc) -> Spark :
  découpage de l'en-tête, nettoyage des fins de ligne CRLF, marqueurs WARN et alerte, état par bloc
  (`applyInPandasWithState`), timeout en temps des événements (watermark de 1 min), jugement après 5 min
  d'inactivité, cumul entre sessions, oubli du bloc 24 h après sa dernière ligne.
- **Protocole** : les mêmes 300 000 lignes rejouées en batch avec `jugements()` de E10 et le même modèle ;
  comparaison session par session, en excluant les 3 dernières minutes que le watermark ne peut pas atteindre.

| Contrôle | Batch | Streaming |
|---|---|---|
| Sessions jugées | 19 808 | 19 808 |
| Sessions d'un seul côté | 0 | 0 |
| Doublons | - | 0 |
| Cumuls identiques | 100 % | |
| Décisions identiques | 100 % | |
| Écart de score maximal | 0,0 | |
| Blocs signalés | 339 | 339 (339 en commun) |

- **Déterminisme** : deux exécutions successives donnent les mêmes jugements, batch par batch.
- **Débit** : environ 20 000 lignes en 13 à 16 s par micro-batch (2 cœurs, 2 Go), soit environ 1 500 lignes/s,
  contre environ 80 lignes/s produites par le cluster HDFS d'origine (11,2 M lignes en 39 h) : environ 19 fois le
  débit réel.
- **Pour information, comparaison aux étiquettes** (blocs de la période d'ENTRAÎNEMENT, fenêtre de 35 min) :
  précision 0,997 (338 vrais positifs, 1 faux positif), rappel 0,416. Le rappel est limité par la fenêtre
  d'observation : la plupart des blocs n'ont eu qu'une session jugée (hypothèse à vérifier sur une fenêtre plus longue).

**Lecture** : le passage au temps réel ne modifie en rien la détection. Les performances de E10 sont donc celles du
pipeline streaming. Profils d'alerte observés : « 4 lignes + 1 alerte » (score 0,650), alors que « 4 lignes » seules
(0,569) et « 20 lignes + 2 alertes » (0,515) ne déclenchent pas d'alerte : c'est la COMBINAISON qui est anormale.
Le profil « 2 lignes » tombe exactement sur le seuil (0,57848) : sa détection est sensible au choix du seuil.
Un mot inquiétant ne suffit pas : le template 35 (« Got exception while serving », 356 207 lignes) est une
opération de lecture courante, présente dans des blocs normaux.

## E12 - Criticité des alertes (04/12/2026)

- **Script** : `src/detection/criticite_e12.py` - **Résultats** : `results/e12_criticite.json`
- **Protocole** : période de TEST de E10 (20 % des blocs les plus récents), modèle exporté (sessions de 5 min,
  seuil 0,5785). Pour chaque bloc signalé, on prend son PREMIER jugement anormal (celui qui déclenche l'alerte en
  streaming) et on mesure la part de vraies anomalies selon la présence d'un signal d'erreur (n_warn > 0 ou
  n_alertes > 0) et selon le niveau du score (seuil 0,65).
- 1 441 blocs signalés, précision globale 0,983 (identique à E10).

| Signal d'erreur | Score ≥ 0,65 | Blocs | Précision |
|---|---|---|---|
| non | non | 556 | 0,966 |
| non | oui | 77 | 0,935 |
| oui | non | 755 | 1,000 |
| oui | oui | 53 | 1,000 |
| **oui (total)** | | **808** | **1,000** |
| **non (total)** | | **633** | **0,962** |

**Lecture** : les 24 fausses alertes du test sont TOUTES sans signal d'erreur ; les 808 alertes accompagnées d'un WARN
ou d'une exception sont toutes justes. À l'inverse, un score élevé ne rend pas l'alerte plus fiable (0,962 contre
0,986) : les scores les plus hauts désignent souvent des blocs rares mais sains (fichiers très lus, comme job.xml).
**Décision (US18)** : CRITIQUE = bloc signalé avec signal d'erreur ; À SURVEILLER = bloc signalé sans signal
d'erreur ; NORMAL sinon. Le score n'est pas utilisé pour la criticité.


## E13 - Alertes automatiques en flux réel (01/01/2027)

- **Code** : `src/streaming/stream_detection.py` (colonne `notifier`, état `niveau_max`, écriture dans le topic
  `alertes-hdfs`), `src/alerting/notificateur.py` (consommateur Kafka, console + `results/alertes.jsonl`, webhook facultatif).
- **Règle (US19)** : une alerte n'est envoyée que si le niveau d'un bloc MONTE (NORMAL -> À SURVEILLER -> CRITIQUE) ;
  jamais deux fois au même niveau, pour limiter la fatigue d'alerte.
- **Protocole** : Spark et le notificateur lancés d'abord, puis envoi des 300 000 lignes dans `logs-hdfs` pendant que
  le flux tourne (les messages du 2 décembre avaient été effacés par la rétention de Kafka, 7 jours par défaut).
- **Résultat** : 362 alertes reçues en direct (176 CRITIQUE, 186 À SURVEILLER) pour 363 jugements en anomalie : le bloc
  jugé deux fois CRITIQUE n'a été notifié qu'une fois. Comptes identiques au tableau de bord Kibana.
- **Lecture** : la chaîne complète fonctionne, du log brut à l'opérateur. Kafka sert de tampon de transit et non de
  stockage : la démonstration doit toujours commencer par l'envoi des logs.

---

## Précautions pour le rapport

1. Le seuil de E7 est calibré avec les étiquettes de la période de validation : méthode non supervisée pour
   l'apprentissage, semi-supervisée pour le seuil.
2. Les étiquettes de HDFS proviennent de règles manuelles, et les anomalies de ce jeu sont réputées faciles à détecter
   par des méthodes simples (Landauer et al., 2024).
3. Ne pas comparer directement nos F1 à ceux des articles : la plupart utilisent un découpage aléatoire, qui surestime
   les résultats (Le & Zhang, 2022).

## Pistes ouvertes

- Modèle supervisé de référence (Random Forest) pour mesurer l'écart avec la détection non supervisée.
- Analyse des fausses alertes restantes (quels profils de blocs normaux trompent le modèle ?).
- En streaming, un bloc n'est complet qu'à sa fin : étudier une détection par fenêtre de temps plutôt que par bloc.