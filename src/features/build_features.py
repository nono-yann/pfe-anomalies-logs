"""
US08 - Construction des features par bloc à partir du parsing Drain3.

Entrées : data/processed/HDFS_structured.csv   (sortie de src/parsing/parse_drain3.py)
          data/raw/preprocessed/anomaly_label.csv
Sortie  : data/processed/features_blocs.parquet (une ligne par bloc, dans l'ordre chronologique)

Features par bloc :
    T1 ... Tn   : nombre d'occurrences de chaque template Drain3
    n_lignes    : nombre total de lignes du bloc
    n_warn      : nombre de lignes de niveau WARN
    n_alertes   : nombre de lignes contenant un mot d'alerte (exception, interrupted...)
"""

import time
from pathlib import Path

import pandas as pd

RACINE = Path(__file__).resolve().parents[2]
ENTREE = RACINE / "data" / "processed" / "HDFS_structured.csv"
LABELS = RACINE / "data" / "raw" / "preprocessed" / "anomaly_label.csv"
SORTIE = RACINE / "data" / "processed" / "features_blocs.parquet"
TAILLE_PAQUET = 1_000_000   # lignes lues à la fois


def main():
    debut = time.perf_counter()
    comptages, infos = [], []
    colonnes = ["ligne", "niveau", "bloc", "template_id", "alerte"]

    # Lecture par paquets : on ne charge jamais les 11 millions de lignes d'un coup.
    lecteur = pd.read_csv(ENTREE, usecols=colonnes, chunksize=TAILLE_PAQUET)
    for i, paquet in enumerate(lecteur, start=1):
        paquet = paquet.dropna(subset=["bloc"])             # lignes sans bloc : ignorées
        # Tableau croisé : une ligne par bloc, une colonne par template, valeur = nombre d'occurrences
        comptages.append(pd.crosstab(paquet["bloc"], paquet["template_id"]))
        paquet["warn"] = (paquet["niveau"] == "WARN").astype(int)
        infos.append(paquet.groupby("bloc").agg(
            premiere_ligne=("ligne", "min"),
            n_lignes=("ligne", "size"),
            n_warn=("warn", "sum"),
            n_alertes=("alerte", "sum"),
        ))
        print(f"  paquet {i} traité ({i * TAILLE_PAQUET:,} lignes)")

    # Un bloc peut être à cheval sur deux paquets : on additionne ses comptes.
    X = pd.concat(comptages).fillna(0).groupby(level=0).sum().astype(int)
    X = X[sorted(X.columns)]
    X.columns = [f"T{c}" for c in X.columns]
    infos = pd.concat(infos).groupby(level=0).agg(
        {"premiere_ligne": "min", "n_lignes": "sum", "n_warn": "sum", "n_alertes": "sum"}
    )

    # Assemblage, ajout des étiquettes, tri chronologique
    features = infos.join(X)
    labels = pd.read_csv(LABELS).set_index("BlockId")
    features = features.join(labels).sort_values("premiere_ligne")
    features.index.name = "bloc"

    sans_label = features["Label"].isna().sum()
    n_anomalies = (features["Label"] == "Anomaly").sum()
    features.to_parquet(SORTIE)

    print(f"\nBlocs                : {len(features):,}")
    print(f"Templates (colonnes) : {X.shape[1]}")
    print(f"Blocs sans étiquette : {sans_label}")
    print(f"Anomalies            : {n_anomalies:,} ({n_anomalies / len(features):.2%})")
    print(f"Blocs avec alerte    : {(features['n_alertes'] > 0).sum():,}")
    print(f"Durée                : {time.perf_counter() - debut:.1f} s")
    print(f"Enregistré dans      : {SORTIE.relative_to(RACINE)}")


if __name__ == "__main__":
    main()