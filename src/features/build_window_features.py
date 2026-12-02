"""
US13 (préparation hors ligne) - Features par bloc ET par fenêtre de temps fixe.

Entrée : data/processed/HDFS_structured.csv (sortie de src/parsing/parse_drain3.py)
Sortie : data/processed/features_fenetres_<taille>.parquet
         une ligne par couple (bloc, fenêtre) : n_lignes, n_warn, n_alertes

Usage :
    python src/features/build_window_features.py          # fenêtres de 60 secondes
    python src/features/build_window_features.py 300s     # fenêtres de 5 minutes

Le temps utilisé est celui écrit dans les logs (temps des événements), pas l'heure de traitement :
les résultats sont reproductibles quelle que soit la vitesse de rejeu.
"""

import sys
import time
from pathlib import Path

import pandas as pd

RACINE = Path(__file__).resolve().parents[2]
ENTREE = RACINE / "data" / "processed" / "HDFS_structured.csv"
TAILLE_FENETRE = sys.argv[1] if len(sys.argv) > 1 else "60s"
SORTIE = RACINE / "data" / "processed" / f"features_fenetres_{TAILLE_FENETRE}.parquet"
TAILLE_PAQUET = 1_000_000


def main():
    debut = time.perf_counter()
    morceaux = []
    colonnes = ["ligne", "date", "heure", "niveau", "bloc", "alerte"]

    # dtype=str : sinon « 081109 » serait lu comme le nombre 81109 et perdrait son zéro.
    lecteur = pd.read_csv(ENTREE, usecols=colonnes, chunksize=TAILLE_PAQUET,
                          dtype={"date": str, "heure": str})
    for i, p in enumerate(lecteur, start=1):
        p = p.dropna(subset=["bloc"])
        # Horodatage du log, puis début de la fenêtre qui le contient (arrondi vers le bas)
        p["horodatage"] = pd.to_datetime(p["date"] + p["heure"], format="%y%m%d%H%M%S")
        p["fenetre"] = p["horodatage"].dt.floor(TAILLE_FENETRE)
        p["warn"] = (p["niveau"] == "WARN").astype(int)
        morceaux.append(p.groupby(["bloc", "fenetre"]).agg(
            premiere_ligne=("ligne", "min"),
            n_lignes=("ligne", "size"),
            n_warn=("warn", "sum"),
            n_alertes=("alerte", "sum"),
        ))
        print(f"  paquet {i} traité")

    # Un couple (bloc, fenêtre) peut être à cheval sur deux paquets : on additionne.
    f = (pd.concat(morceaux)
         .groupby(level=[0, 1])
         .agg({"premiere_ligne": "min", "n_lignes": "sum", "n_warn": "sum", "n_alertes": "sum"})
         .reset_index()
         .sort_values("premiere_ligne"))
    f.to_parquet(SORTIE, index=False)

    par_bloc = f.groupby("bloc").size()
    print(f"\nTaille des fenêtres   : {TAILLE_FENETRE}")
    print(f"Couples (bloc, fenêtre) : {len(f):,}")
    print(f"Blocs distincts       : {par_bloc.size:,}")
    print(f"Fenêtres par bloc     : moyenne {par_bloc.mean():.1f}, médiane {par_bloc.median():.0f}, max {par_bloc.max()}")
    print(f"Période couverte      : {f['fenetre'].min()} → {f['fenetre'].max()}")
    print(f"Durée                 : {time.perf_counter() - debut:.1f} s")
    print(f"Enregistré dans       : {SORTIE.relative_to(RACINE)}")


if __name__ == "__main__":
    main()