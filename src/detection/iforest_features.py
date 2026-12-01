"""
US08 - Isolation Forest sur NOS features (parsing Drain3) comparé à la matrice Loghub.

Même protocole que la baseline (src/detection/baseline_iforest.py) :
découpage chronologique 80/20, contamination="auto", graine 42.
"""

import json

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from baseline_iforest import GRAINE, RACINE, charger_donnees, evaluer

FEATURES = RACINE / "data" / "processed" / "features_blocs.parquet"


def entrainer_evaluer(X, y):
    """Entraîne Isolation Forest sur les 80 % premiers blocs et l'évalue sur les 20 % suivants."""
    coupure = int(len(X) * 0.8)
    modele = IsolationForest(n_estimators=100, contamination="auto",
                             random_state=GRAINE, n_jobs=-1).fit(X[:coupure])
    pred = (modele.predict(X[coupure:]) == -1).astype(int)
    score = -modele.score_samples(X[coupure:])
    m = evaluer(y[coupure:], pred, score)
    m["n_features"] = X.shape[1]
    m["profils_distincts"] = int(len(np.unique(X, axis=0)))
    m["taux_anomalies_test"] = round(float(y[coupure:].mean()), 4)
    return m


def main():
    resultats = {}

    # 1. Référence : la matrice préparée par Loghub (29 événements)
    X_ref, y_ref, _ = charger_donnees()
    resultats["Loghub (29 evenements)"] = entrainer_evaluer(X_ref, y_ref)

    # 2 à 4. Nos features, construites à partir du parsing Drain3
    df = pd.read_parquet(FEATURES)
    y = (df["Label"] == "Anomaly").astype(int).to_numpy()
    templates = [c for c in df.columns if c.startswith("T")]
    indicateurs = ["n_lignes", "n_warn", "n_alertes"]
    configurations = {
        "Drain3 : templates": templates,
        "Drain3 : templates + indicateurs": templates + indicateurs,
        "Drain3 : indicateurs seuls": indicateurs,
    }
    for nom, colonnes in configurations.items():
        resultats[nom] = entrainer_evaluer(df[colonnes].to_numpy(dtype=float), y)

    # Tableau récapitulatif
    entete = (f"{'Configuration':<34}{'Feat.':>6}{'Profils':>9}{'Préc.':>8}{'Rappel':>8}"
              f"{'F1':>8}{'Taux FP':>9}{'ROC-AUC':>9}{'PR-AUC':>8}")
    print(entete)
    print("-" * len(entete))
    for nom, m in resultats.items():
        print(f"{nom:<34}{m['n_features']:>6}{m['profils_distincts']:>9}{m['precision']:>8}"
              f"{m['rappel']:>8}{m['f1']:>8}{m['taux_faux_positifs']:>9}{m['roc_auc']:>9}{m['pr_auc']:>8}")
    print(f"\nPart d'anomalies dans le test : "
          f"{', '.join(f'{m['taux_anomalies_test']:.2%}' for m in resultats.values())}")

    with open(RACINE / "results" / "iforest_features_drain3.json", "w", encoding="utf-8") as f:
        json.dump(resultats, f, indent=2, ensure_ascii=False)
    print("Résultats enregistrés dans results/iforest_features_drain3.json")


if __name__ == "__main__":
    main()