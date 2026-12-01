"""
US09 - Détecteur de référence : Isolation Forest sur HDFS_v1 (Loghub).

Entrée : data/raw/preprocessed/Event_occurrence_matrix.csv
         (une ligne par bloc HDFS : nombre d'occurrences de chacun des 29 événements)
Sorties : models/iforest_baseline.joblib (modèle entraîné, réutilisé plus tard en streaming)
          results/baseline_iforest.json  (métriques)

Protocole :
- découpage CHRONOLOGIQUE : 80 % premiers blocs pour l'entraînement, 20 % suivants pour le test
  (un découpage aléatoire surestime les résultats, cf. Le & Zhang, ICSE 2022) ;
- les étiquettes ne servent PAS à l'entraînement (méthode non supervisée), seulement à l'évaluation ;
- deux réglages du seuil comparés : contamination="auto" et contamination = part d'anomalies observée.
"""

import json
import time
from pathlib import Path

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (average_precision_score, confusion_matrix, f1_score,
                             precision_score, recall_score, roc_auc_score)

# --- Chemins et réglages -------------------------------------------------------
# parents[2] : on remonte de src/detection/ jusqu'à la racine du projet.
RACINE = Path(__file__).resolve().parents[2]
FICHIER = RACINE / "data" / "raw" / "preprocessed" / "Event_occurrence_matrix.csv"
DOSSIER_MODELES = RACINE / "models"
DOSSIER_RESULTATS = RACINE / "results"
PART_ENTRAINEMENT = 0.8   # 80 % des blocs pour apprendre, 20 % pour tester
GRAINE = 42               # fixe le hasard : mêmes résultats à chaque exécution


def charger_donnees():
    """Lit la matrice et sépare les caractéristiques (X) des étiquettes (y)."""
    df = pd.read_csv(FICHIER)
    colonnes = [c for c in df.columns if c.startswith("E")]   # E1 ... E29
    X = df[colonnes].to_numpy(dtype=float)
    y = (df["Label"] == "Fail").astype(int).to_numpy()        # 1 = anomalie, 0 = normal
    return X, y, colonnes


def evaluer(y_vrai, y_predit, score_anomalie):
    """Calcule les métriques de la démarche de validation."""
    vn, fp, fn, vp = confusion_matrix(y_vrai, y_predit, labels=[0, 1]).ravel()
    return {
        "precision": round(precision_score(y_vrai, y_predit, zero_division=0), 4),
        "rappel": round(recall_score(y_vrai, y_predit, zero_division=0), 4),
        "f1": round(f1_score(y_vrai, y_predit, zero_division=0), 4),
        "taux_faux_positifs": round(fp / (fp + vn), 4),
        "roc_auc": round(roc_auc_score(y_vrai, score_anomalie), 4),
        "pr_auc": round(average_precision_score(y_vrai, score_anomalie), 4),
        "vrais_positifs": int(vp), "faux_positifs": int(fp),
        "faux_negatifs": int(fn), "vrais_negatifs": int(vn),
    }


def main():
    X, y, colonnes = charger_donnees()

    # Découpage chronologique : les blocs sont rangés dans l'ordre de leur apparition.
    coupure = int(len(X) * PART_ENTRAINEMENT)
    X_train, X_test = X[:coupure], X[coupure:]
    y_train, y_test = y[:coupure], y[coupure:]
    taux_train = y_train.mean()

    print(f"Blocs : {len(X)} | {len(colonnes)} événements")
    print(f"Entraînement : {len(X_train)} blocs ({taux_train:.2%} d'anomalies)")
    print(f"Test         : {len(X_test)} blocs ({y_test.mean():.2%} d'anomalies)\n")

    resultats = {}
    for nom, contamination in [("auto", "auto"), ("taux_observe", float(taux_train))]:
        modele = IsolationForest(n_estimators=100, contamination=contamination,
                                 random_state=GRAINE, n_jobs=-1)

        # Entraînement : X_train seulement, SANS les étiquettes.
        debut = time.perf_counter()
        modele.fit(X_train)
        duree_entrainement = time.perf_counter() - debut

        # Prédiction : scikit-learn renvoie -1 pour une anomalie et 1 pour un bloc normal.
        debut = time.perf_counter()
        y_predit = (modele.predict(X_test) == -1).astype(int)
        duree_prediction = time.perf_counter() - debut

        # score_samples : plus il est bas, plus le bloc est anormal. On inverse le signe.
        score_anomalie = -modele.score_samples(X_test)

        metriques = evaluer(y_test, y_predit, score_anomalie)
        metriques["duree_entrainement_s"] = round(duree_entrainement, 2)
        metriques["latence_par_bloc_ms"] = round(1000 * duree_prediction / len(X_test), 4)
        resultats[nom] = metriques

        print(f"--- Isolation Forest, contamination = {nom} ---")
        for cle, valeur in metriques.items():
            print(f"{cle:>22} : {valeur}")
        print()

        if nom == "taux_observe":
            DOSSIER_MODELES.mkdir(exist_ok=True)
            joblib.dump(modele, DOSSIER_MODELES / "iforest_baseline.joblib")

    DOSSIER_RESULTATS.mkdir(exist_ok=True)
    with open(DOSSIER_RESULTATS / "baseline_iforest.json", "w", encoding="utf-8") as f:
        json.dump(resultats, f, indent=2, ensure_ascii=False)
    print("Modèle et métriques enregistrés.")


if __name__ == "__main__":
    main()