"""
US13 - Évaluation de la détection par fenêtres de temps fixes.

Un bloc est signalé dès qu'UNE de ses fenêtres dépasse le seuil (score du bloc = score maximal).
Métriques calculées par bloc (comparables à la détection par bloc entier), plus le délai de détection.

Usage :
    python src/detection/iforest_fenetres.py          # fenêtres de 60 s
    python src/detection/iforest_fenetres.py 300s     # nécessite features_fenetres_300s.parquet
"""

import json
import sys

import pandas as pd
from sklearn.ensemble import IsolationForest

from baseline_iforest import GRAINE, RACINE, evaluer
from experiences_iforest import seuil_optimal

TAILLE = sys.argv[1] if len(sys.argv) > 1 else "60s"
FENETRES = RACINE / "data" / "processed" / f"features_fenetres_{TAILLE}.parquet"
BLOCS = RACINE / "data" / "processed" / "features_blocs.parquet"


def main():
    # Blocs dans l'ordre chronologique, avec leur étiquette et leur période (60/20/20)
    blocs = pd.read_parquet(BLOCS, columns=["premiere_ligne", "Label"])
    blocs["y"] = (blocs["Label"] == "Anomaly").astype(int)
    n = len(blocs)
    c1, c2 = int(n * 0.6), int(n * 0.8)
    periode = pd.Series("train", index=blocs.index)
    periode.iloc[c1:c2] = "val"
    periode.iloc[c2:] = "test"
    est_val = (periode == "val").to_numpy()
    est_test = (periode == "test").to_numpy()

    f = pd.read_parquet(FENETRES)
    f["periode"] = f["bloc"].map(periode)
    debut_bloc = f.groupby("bloc")["fenetre"].min()
    taille = pd.Timedelta(TAILLE)

    configurations = {
        "n_lignes + n_warn": ["n_lignes", "n_warn"],
        "3 indicateurs": ["n_lignes", "n_warn", "n_alertes"],
    }
    resultats = {}
    for nom, colonnes in configurations.items():
        X = f[colonnes].to_numpy(dtype=float)
        dans_train = (f["periode"] == "train").to_numpy()
        modele = IsolationForest(n_estimators=100, contamination="auto",
                                 random_state=GRAINE, n_jobs=-1).fit(X[dans_train])
        f["score"] = -modele.score_samples(X)

        # Score d'un bloc = score de sa pire fenêtre
        score_bloc = f.groupby("bloc")["score"].max().reindex(blocs.index).to_numpy()
        y = blocs["y"].to_numpy()

        # Seuil choisi sur la validation, appliqué au test
        seuil, _ = seuil_optimal(y[est_val], score_bloc[est_val])
        m = evaluer(y[est_test], (score_bloc[est_test] >= seuil).astype(int), score_bloc[est_test])

        # Délai de détection des anomalies détectées dans le test
        alertes = f[(f["score"] >= seuil) & (f["periode"] == "test")]
        premiere_alerte = alertes.groupby("bloc")["fenetre"].min()
        anomalies_test = blocs.index[est_test & (y == 1)]
        detectees = anomalies_test.intersection(premiere_alerte.index)
        delais = (premiere_alerte[detectees] + taille - debut_bloc[detectees]).dt.total_seconds()
        m["delai_median_s"] = float(delais.median())
        m["delai_90pct_s"] = float(delais.quantile(0.9))
        m["delai_max_s"] = float(delais.max())
        m["seuil"] = round(seuil, 4)
        resultats[nom] = m

    print(f"Fenêtres de {TAILLE} | métriques par bloc sur la période de test\n")
    entete = (f"{'Features':<20}{'Préc.':>8}{'Rappel':>8}{'F1':>8}{'Taux FP':>9}{'ROC-AUC':>9}"
              f"{'PR-AUC':>8}{'Délai médian':>14}{'Délai 90 %':>12}")
    print(entete)
    print("-" * len(entete))
    for nom, m in resultats.items():
        print(f"{nom:<20}{m['precision']:>8}{m['rappel']:>8}{m['f1']:>8}{m['taux_faux_positifs']:>9}"
              f"{m['roc_auc']:>9}{m['pr_auc']:>8}{m['delai_median_s']:>12.0f} s{m['delai_90pct_s']:>10.0f} s")
    print("\nRéférence par bloc entier (E7) : n_lignes + n_warn -> F1 = 0,941")

    with open(RACINE / "results" / f"iforest_fenetres_{TAILLE}.json", "w", encoding="utf-8") as fichier:
        json.dump(resultats, fichier, indent=2, ensure_ascii=False)
    print(f"Résultats enregistrés dans results/iforest_fenetres_{TAILLE}.json")


if __name__ == "__main__":
    main()