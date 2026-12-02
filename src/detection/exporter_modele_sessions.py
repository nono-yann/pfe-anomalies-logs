"""
Export du modèle retenu en E10 : Isolation Forest sur sessions d'inactivité de 5 minutes,
3 indicateurs cumulés (n_lignes, n_warn, n_alertes), seuil choisi sur la validation.

À lancer DANS le conteneur Spark (même version de scikit-learn que le streaming) :
MSYS_NO_PATHCONV=1 docker exec -it -w /app/src/detection spark-master python3 exporter_modele_sessions.py
"""
import json

import joblib
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest

from baseline_iforest import GRAINE, RACINE, evaluer
from experiences_iforest import seuil_optimal
from iforest_sessions import BLOCS, charger_lignes, jugements

DELAI_S = 300                                    # 5 minutes d'inactivité
FEATURES = ["n_lignes", "n_warn", "n_alertes"]   # l'ORDRE compte : Spark devra le respecter
SORTIE_MODELE = RACINE / "models" / "iforest_sessions_5min.joblib"
SORTIE_JSON = RACINE / "results" / "modele_streaming.json"


def main():
    df = charger_lignes()
    categories = df["bloc"].cat.categories

    # Même découpage chronologique 60/20/20 que E10
    blocs = pd.read_parquet(BLOCS, columns=["Label"])
    n = len(blocs)
    c1, c2 = int(n * 0.6), int(n * 0.8)
    periode = pd.Series("train", index=blocs.index)
    periode.iloc[c1:c2] = "val"
    periode.iloc[c2:] = "test"
    per_code = periode.reindex(categories).to_numpy()
    y_code = (blocs["Label"].reindex(categories) == "Anomaly").astype(int).to_numpy()
    est_val, est_test = per_code == "val", per_code == "test"

    # Mêmes jugements, même modèle, même score que E10
    j = jugements(df, DELAI_S)
    dans_train = per_code[j["bloc"].to_numpy()] == "train"
    X = j[FEATURES].to_numpy(dtype=float)
    modele = IsolationForest(n_estimators=100, contamination="auto",
                             random_state=GRAINE, n_jobs=-1).fit(X[dans_train])
    j["score"] = -modele.score_samples(X)
    score_bloc = j.groupby("bloc")["score"].max().reindex(range(len(categories))).to_numpy()

    seuil, _ = seuil_optimal(y_code[est_val], score_bloc[est_val])
    seuil = float(seuil)
    m = evaluer(y_code[est_test], (score_bloc[est_test] >= seuil).astype(int), score_bloc[est_test])

    # Sauvegarde : tout ce dont le streaming a besoin, dans un seul fichier
    paquet = {"modele": modele, "seuil": seuil, "features": FEATURES, "delai_s": DELAI_S,
              "sklearn": sklearn.__version__}
    joblib.dump(paquet, SORTIE_MODELE)

    infos = {"seuil": seuil, "features": FEATURES, "delai_s": DELAI_S,
             "sklearn": sklearn.__version__, "test": m}
    SORTIE_JSON.write_text(json.dumps(infos, indent=2, default=float), encoding="utf-8")

    print(f"scikit-learn {sklearn.__version__} | seuil = {seuil:.4f}")
    print("Test :", {k: round(float(v), 3) for k, v in m.items()})
    print(f"Modèle enregistré : {SORTIE_MODELE}")

    # Contrôle de bon sens : quelques sessions types
    exemples = pd.DataFrame([[19, 0, 0], [20, 0, 0], [4, 0, 0], [20, 1, 0], [20, 0, 2]], columns=FEATURES)
    exemples["score"] = -modele.score_samples(exemples.to_numpy(dtype=float))
    exemples["alerte"] = exemples["score"] >= seuil
    print(exemples.to_string(index=False))


if __name__ == "__main__":
    main()