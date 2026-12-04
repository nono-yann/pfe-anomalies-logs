"""
E12 - Criticité : une alerte accompagnée de WARN ou d'exceptions est-elle plus fiable ?

Sur la période de TEST de E10 (20 % des blocs les plus récents), on prend le premier jugement anormal de
chaque bloc signalé et on mesure la part de vraies anomalies selon :
- la présence d'un signal d'erreur (n_warn > 0 ou n_alertes > 0) au moment de l'alerte ;
- le niveau du score (au-dessus ou au-dessous de 0,65).

À lancer dans le conteneur Spark (même scikit-learn que le modèle) :
MSYS_NO_PATHCONV=1 docker exec -it -w /app/src/detection spark-master python3 criticite_e12.py
"""
import json

import joblib
import pandas as pd

from baseline_iforest import RACINE
from iforest_sessions import BLOCS, charger_lignes, jugements

SCORE_HAUT = 0.65


def main():
    paquet = joblib.load(RACINE / "models" / "iforest_sessions_5min.joblib")
    df = charger_lignes()
    categories = df["bloc"].cat.categories

    blocs = pd.read_parquet(BLOCS, columns=["Label"])            # ordre chronologique
    est_test = pd.Series(False, index=blocs.index)
    est_test.iloc[int(len(blocs) * 0.8):] = True                  # même découpage que E10
    test_code = est_test.reindex(categories).to_numpy()
    y_code = (blocs["Label"].reindex(categories) == "Anomaly").astype(int).to_numpy()

    j = jugements(df, paquet["delai_s"])
    j["score"] = -paquet["modele"].score_samples(j[paquet["features"]].to_numpy(dtype=float))
    j = j[test_code[j["bloc"].to_numpy()] & (j["score"] >= paquet["seuil"])]

    # Premier jugement anormal de chaque bloc : c'est lui qui déclenche l'alerte en streaming
    alerte = j.sort_values("decision").groupby("bloc").first()
    alerte["signal_erreur"] = (alerte["n_warn"] > 0) | (alerte["n_alertes"] > 0)
    alerte["score_haut"] = alerte["score"] >= SCORE_HAUT
    alerte["vraie_anomalie"] = y_code[alerte.index.to_numpy()]

    print(f"Blocs signalés sur le test : {len(alerte)} | précision globale : {alerte['vraie_anomalie'].mean():.3f}\n")
    resultats = {}
    for cle in [["signal_erreur"], ["score_haut"], ["signal_erreur", "score_haut"]]:
        t = alerte.groupby(cle)["vraie_anomalie"].agg(blocs="count", precision="mean")
        print(t.round(3).to_string(), "\n")
        resultats[" + ".join(cle)] = {str(k): {"blocs": int(v["blocs"]), "precision": round(float(v["precision"]), 4)}
                                      for k, v in t.iterrows()}

    sortie = RACINE / "results" / "e12_criticite.json"
    sortie.write_text(json.dumps(resultats, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Résultats : {sortie}")


if __name__ == "__main__":
    main()