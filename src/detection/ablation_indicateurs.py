"""
US08 - Ablation : quel indicateur porte le signal ?

Teste chaque indicateur seul, par paires, les trois ensemble, et les 45 templates pour comparer.
Découpage chronologique 60 / 20 / 20 : entraînement / validation (choix du seuil) / test.
"""

import json
from itertools import combinations

import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score

from baseline_iforest import GRAINE, RACINE, evaluer
from experiences_iforest import seuil_optimal

FEATURES = RACINE / "data" / "processed" / "features_blocs.parquet"


def main():
    df = pd.read_parquet(FEATURES)
    y = (df["Label"] == "Anomaly").astype(int).to_numpy()
    n = len(df)
    c1, c2 = int(n * 0.6), int(n * 0.8)

    # Toutes les combinaisons de 1, 2 et 3 indicateurs, plus les templates pour comparer
    indicateurs = ["n_lignes", "n_warn", "n_alertes"]
    configurations = {" + ".join(c): list(c) for k in (1, 2, 3) for c in combinations(indicateurs, k)}
    configurations["templates (45)"] = [c for c in df.columns if c.startswith("T")]

    resultats = {}
    for nom, colonnes in configurations.items():
        X = df[colonnes].to_numpy(dtype=float)
        modele = IsolationForest(n_estimators=100, contamination="auto",
                                 random_state=GRAINE, n_jobs=-1).fit(X[:c1])
        score_va = -modele.score_samples(X[c1:c2])
        score_te = -modele.score_samples(X[c2:])

        # Seuil choisi sur la validation, appliqué tel quel au test
        seuil, _ = seuil_optimal(y[c1:c2], score_va)
        m = evaluer(y[c2:], (score_te >= seuil).astype(int), score_te)
        # Pour comparer : le F1 avec le seuil par défaut
        m["f1_seuil_auto"] = round(f1_score(y[c2:], (modele.predict(X[c2:]) == -1).astype(int)), 4)
        resultats[nom] = m

    entete = (f"{'Configuration':<34}{'F1 auto':>8}{'Préc.':>8}{'Rappel':>8}{'F1 val.':>8}"
              f"{'Taux FP':>9}{'ROC-AUC':>9}{'PR-AUC':>8}")
    print(entete)
    print("-" * len(entete))
    for nom, m in resultats.items():
        print(f"{nom:<34}{m['f1_seuil_auto']:>8}{m['precision']:>8}{m['rappel']:>8}{m['f1']:>8}"
              f"{m['taux_faux_positifs']:>9}{m['roc_auc']:>9}{m['pr_auc']:>8}")
    print("\nF1 auto = seuil par défaut | Préc., Rappel, F1 val., Taux FP = seuil choisi sur la validation")

    with open(RACINE / "results" / "ablation_indicateurs.json", "w", encoding="utf-8") as f:
        json.dump(resultats, f, indent=2, ensure_ascii=False)
    print("Résultats enregistrés dans results/ablation_indicateurs.json")


if __name__ == "__main__":
    main()