# Données du projet

Les données ne sont **pas versionnées dans Git** (trop volumineuses : 1,7 Go une fois décompressées).
Chaque membre les télécharge en suivant cette notice.

## Jeu utilisé : HDFS_v1 (Loghub)

Logs du système de fichiers distribué Hadoop (HDFS), générés dans un cloud privé avec des charges de test,
puis étiquetés manuellement par des règles. Les logs sont regroupés par identifiant de bloc (`blk_...`) :
chaque bloc est étiqueté `Normal` ou `Anomaly`.

## Télécharger (depuis la racine du projet, dans Git Bash)

```bash
mkdir -p data/raw
curl -L "https://zenodo.org/records/8196385/files/HDFS_v1.zip?download=1" -o data/raw/HDFS_v1.zip
cd data/raw && unzip HDFS_v1.zip && cd ../..
```

Taille de l'archive : environ 178 Mo. Sur les PC de l'école, copier plutôt `HDFS_v1.zip` depuis une clé USB.

## Arborescence attendue

```
data/raw/
├── HDFS_v1.zip
├── HDFS.log                          # logs bruts (1,5 Go)
├── README.md                         # notice Loghub
└── preprocessed/
    ├── anomaly_label.csv             # étiquette de chaque bloc (BlockId, Label)
    ├── HDFS.log_templates.csv        # les 29 templates de référence
    ├── Event_traces.csv              # suite ordonnée des événements par bloc
    ├── Event_occurrence_matrix.csv   # nombre d'occurrences de chaque événement par bloc
    └── HDFS.npz                      # mêmes données au format NumPy
```

## Vérifier l'intégrité

```bash
wc -l data/raw/HDFS.log                                         # attendu : 11175629
tail -n +2 data/raw/preprocessed/anomaly_label.csv | wc -l      # attendu : 575061
grep -c ",Anomaly" data/raw/preprocessed/anomaly_label.csv      # attendu : 16838
```

## Chiffres clés (mesurés le 01/12/2026)

| Mesure | Valeur |
|---|---|
| Lignes de logs | 11 175 629 |
| Blocs étiquetés | 575 061 |
| Blocs normaux | 558 223 |
| Blocs anormaux | 16 838 (2,93 %) |
| Templates de référence | 29 |
| Période couverte | environ 38,7 heures (novembre 2008) |

Les données sont très déséquilibrées : on évalue avec la précision, le rappel et le F1, pas l'exactitude.

## Format d'une ligne

```
081109 203518 143 INFO dfs.DataNode$DataXceiver: Receiving block blk_-1608999687919862906 src: /10.250.19.102:54106 dest: /10.250.19.102:50010
```

Date (AAMMJJ) · heure (HHMMSS) · numéro de processus · niveau · composant · message.

## Licence et citation

Données publiées sur Zenodo sous licence **CC BY 4.0** (réutilisation libre avec citation de la source).
Citer :
- W. Xu, L. Huang, A. Fox, D. Patterson, M. Jordan. *Detecting Large-Scale System Problems by Mining Console Logs*. SOSP, 2009.
- J. Zhu, S. He, P. He, J. Liu, M. R. Lyu. *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics*. ISSRE, 2023.