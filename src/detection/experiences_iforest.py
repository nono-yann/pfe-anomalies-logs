"""
US09 - Expériences d'amélioration du détecteur Isolation Forest.

Compare 4 configurations sur le MÊME découpage chronologique :
    entraînement 60 % | validation 20 % | test 20 %

    1. brut  + seuil auto        (référence)
    2. brut  + seuil choisi sur la validation
    3. log   + seuil auto
    4. log   + seuil choisi sur la validation

- « log » : chaque comptage x est remplacé par log(1 + x), pour tasser les grosses valeurs.
- Le seuil « validation » est celui qui maximise le F1 sur la période de validation.
  Il est ensuite appliqué tel quel sur le test, que le modèle n'a jamais vu.
"""

import json

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.metrics import precision_recall_curve

# On réutilise les fonctions du script de base (même dossier).
from baseline_iforest import GRAINE, RACINE, charger_donnees, evaluer


def seuil_optimal(y_val, score_val):
    """Cherche le seuil de score qui donne le meilleur F1 sur la validation."""
    precision, rappel, seuils = precision_recall_curve(y_val, score_val)
    f1 = 2 * precision * rappel / (precision + rappel + 1e-12)   # 1e-12 évite une division par 0
    meilleur = int(np.argmax(f1[:-1]))   # le dernier point de la courbe n'a pas de seuil associé
    return float(seuils[meilleur]), float(f1[meilleur])


def main():
    X, y, _ = charger_donnees()
    n = len(X)
    c1, c2 = int(n * 0.6), int(n * 0.8)
    y_val, y_test = y[c1:c2], y[c2:]

    print(f"Entraînement : {c1} blocs ({y[:c1].mean():.2%} d'anomalies)")
    print(f"Validation   : {c2 - c1} blocs ({y_val.mean():.2%} d'anomalies)")
    print(f"Test         : {n - c2} blocs ({y_test.mean():.2%} d'anomalies)\n")

    resultats = {}
    for transfo in ["brut", "log"]:
        # Transformation des comptages : aucune, ou log(1 + x).
        prep = (lambda M: M) if transfo == "brut" else np.log1p
        X_tr, X_va, X_te = prep(X[:c1]), prep(X[c1:c2]), prep(X[c2:])

        modele = IsolationForest(n_estimators=100, contamination="auto",
                                 random_state=GRAINE, n_jobs=-1).fit(X_tr)
        score_va = -modele.score_samples(X_va)   # plus c'est haut, plus c'est anormal
        score_te = -modele.score_samples(X_te)

        # a) Seuil par défaut de scikit-learn
        pred_auto = (modele.predict(X_te) == -1).astype(int)
        resultats[f"{transfo} + seuil auto"] = evaluer(y_test, pred_auto, score_te)

        # b) Seuil choisi sur la validation, puis appliqué au test
        seuil, f1_val = seuil_optimal(y_val, score_va)
        pred_val = (score_te >= seuil).astype(int)
        m = evaluer(y_test, pred_val, score_te)
        m["seuil"] = round(seuil, 4)
        m["f1_sur_validation"] = round(f1_val, 4)
        resultats[f"{transfo} + seuil validation"] = m

    # Tableau récapitulatif
    entete = f"{'Configuration':<26}{'Préc.':>8}{'Rappel':>8}{'F1':>8}{'Taux FP':>9}{'ROC-AUC':>9}{'PR-AUC':>8}"
    print(entete)
    print("-" * len(entete))
    for nom, m in resultats.items():
        print(f"{nom:<26}{m['precision']:>8}{m['rappel']:>8}{m['f1']:>8}"
              f"{m['taux_faux_positifs']:>9}{m['roc_auc']:>9}{m['pr_auc']:>8}")

    (RACINE / "results").mkdir(exist_ok=True)
    with open(RACINE / "results" / "experiences_iforest.json", "w", encoding="utf-8") as f:
        json.dump(resultats, f, indent=2, ensure_ascii=False)
    print("\nRésultats enregistrés dans results/experiences_iforest.json")


if __name__ == "__main__":
    main()