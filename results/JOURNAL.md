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