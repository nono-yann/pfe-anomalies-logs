"""
US13 - Option A simulée hors ligne : jugement du bloc après X secondes d'inactivité.

Pour chaque bloc, les lignes sont rejouées dans l'ordre du temps. Une « session » se termine quand le bloc
ne reçoit plus de ligne pendant X secondes : le bloc est alors jugé sur le CUMUL de ses lignes depuis le début.
Si d'autres lignes arrivent plus tard, il est rejugé avec le cumul mis à jour.
Un bloc est signalé dès qu'un de ses jugements dépasse le seuil.

Contrôle : avec un délai « illimité », chaque bloc est jugé une seule fois à la fin -> on doit retrouver E7.
"""

import json

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from baseline_iforest import GRAINE, RACINE, evaluer
from experiences_iforest import seuil_optimal

STRUCT = RACINE / "data" / "processed" / "HDFS_structured.csv"
LIGNES = RACINE / "data" / "processed" / "lignes_compactes.parquet"
BLOCS = RACINE / "data" / "processed" / "features_blocs.parquet"
DELAIS = {"5 min": 300, "30 min": 1800, "1 h": 3600, "3 h": 10800, "illimité": None}
CONFIGURATIONS = {"n_lignes + n_warn": ["n_lignes", "n_warn"],
                  "3 indicateurs": ["n_lignes", "n_warn", "n_alertes"]}


def charger_lignes():
    """Version compacte des 11 M lignes (bloc, horodatage en secondes, warn, alerte), triée par bloc puis par temps."""
    if LIGNES.exists():
        return pd.read_parquet(LIGNES)
    print("Préparation des lignes compactes (une seule fois, environ 2 minutes)...")
    morceaux = []
    for p in pd.read_csv(STRUCT, usecols=["ligne", "date", "heure", "niveau", "bloc", "alerte"],
                         chunksize=1_000_000, dtype={"date": str, "heure": str}):
        p = p.dropna(subset=["bloc"])
        horodatage = pd.to_datetime(p["date"] + p["heure"], format="%y%m%d%H%M%S")
        secondes = (horodatage - pd.Timestamp("1970-01-01")).dt.total_seconds().astype("int64")
        morceaux.append(pd.DataFrame({
            "bloc": p["bloc"].to_numpy(),
            "ts": secondes.to_numpy(),
            "ligne": p["ligne"].to_numpy(),
            "warn": (p["niveau"] == "WARN").to_numpy().astype("int8"),
            "alerte": p["alerte"].to_numpy().astype("int8"),
        }))
    df = pd.concat(morceaux, ignore_index=True)
    df["bloc"] = df["bloc"].astype("category")
    df = df.sort_values(["bloc", "ts", "ligne"], ignore_index=True)
    df.to_parquet(LIGNES)
    return df


def jugements(df, delai):
    """Un jugement par session : cumul des indicateurs depuis le début du bloc, et heure du jugement."""
    code = df["bloc"].cat.codes.to_numpy()
    ts = df["ts"].to_numpy()
    nouveau_bloc = np.r_[True, code[1:] != code[:-1]]
    if delai is None:
        nouvelle_session = nouveau_bloc                      # une seule session par bloc
    else:
        nouvelle_session = nouveau_bloc | (np.r_[0, np.diff(ts)] > delai)
    s = pd.DataFrame({"session": np.cumsum(nouvelle_session), "bloc": code, "ts": ts,
                      "warn": df["warn"].to_numpy(), "alerte": df["alerte"].to_numpy()})
    j = s.groupby("session").agg(bloc=("bloc", "first"), debut=("ts", "min"), fin=("ts", "max"),
                                 n_lignes=("ts", "size"), n_warn=("warn", "sum"), n_alertes=("alerte", "sum"))
    for c in ["n_lignes", "n_warn", "n_alertes"]:
        j[c] = j.groupby("bloc")[c].cumsum()                 # cumul depuis le début du bloc
    j["debut_bloc"] = j.groupby("bloc")["debut"].transform("min")
    j["decision"] = j["fin"] + (delai if delai is not None else 0)   # le jugement tombe X s après la dernière ligne
    return j


def main():
    df = charger_lignes()
    categories = df["bloc"].cat.categories

    blocs = pd.read_parquet(BLOCS, columns=["Label"])          # ordre chronologique
    n = len(blocs)
    c1, c2 = int(n * 0.6), int(n * 0.8)
    periode = pd.Series("train", index=blocs.index)
    periode.iloc[c1:c2] = "val"
    periode.iloc[c2:] = "test"
    per_code = periode.reindex(categories).to_numpy()
    y_code = (blocs["Label"].reindex(categories) == "Anomaly").astype(int).to_numpy()
    est_val, est_test = per_code == "val", per_code == "test"

    resultats = {}
    print(f"{'Délai X':<10}{'Sess./bloc':>11}{'1 session':>10}  {'Features':<19}{'Préc.':>7}{'Rappel':>8}"
          f"{'F1':>7}{'ROC-AUC':>9}{'PR-AUC':>8}{'Délai méd.':>12}{'Délai 90 %':>12}")
    print("-" * 113)
    for nom_delai, delai in DELAIS.items():
        j = jugements(df, delai)
        sessions_par_bloc = j.groupby("bloc").size()
        j["periode"] = per_code[j["bloc"].to_numpy()]
        dans_train = (j["periode"] == "train").to_numpy()

        for nom, colonnes in CONFIGURATIONS.items():
            X = j[colonnes].to_numpy(dtype=float)
            modele = IsolationForest(n_estimators=100, contamination="auto",
                                     random_state=GRAINE, n_jobs=-1).fit(X[dans_train])
            j["score"] = -modele.score_samples(X)
            score_bloc = j.groupby("bloc")["score"].max().reindex(range(len(categories))).to_numpy()

            seuil, _ = seuil_optimal(y_code[est_val], score_bloc[est_val])
            m = evaluer(y_code[est_test], (score_bloc[est_test] >= seuil).astype(int), score_bloc[est_test])

            # Délai : de la première ligne du bloc au premier jugement qui déclenche l'alerte
            alertes = j[(j["score"] >= seuil) & (j["periode"] == "test")]
            premiere = alertes.groupby("bloc")[["decision", "debut_bloc"]].min()
            premiere = premiere[y_code[premiere.index.to_numpy()] == 1]
            delais_min = (premiere["decision"] - premiere["debut_bloc"]) / 60
            m["delai_median_min"] = round(float(delais_min.median()), 1)
            m["delai_90pct_min"] = round(float(delais_min.quantile(0.9)), 1)
            m["sessions_par_bloc"] = round(float(sessions_par_bloc.mean()), 2)
            m["blocs_une_session"] = round(float((sessions_par_bloc == 1).mean()), 4)
            resultats[f"{nom_delai} | {nom}"] = m

            print(f"{nom_delai:<10}{m['sessions_par_bloc']:>11}{m['blocs_une_session']:>10.1%}  {nom:<19}"
                  f"{m['precision']:>7}{m['rappel']:>8}{m['f1']:>7}{m['roc_auc']:>9}{m['pr_auc']:>8}"
                  f"{m['delai_median_min']:>9} min{m['delai_90pct_min']:>9} min")

    with open(RACINE / "results" / "iforest_sessions.json", "w", encoding="utf-8") as f:
        json.dump(resultats, f, indent=2, ensure_ascii=False)
    print("\nRéférence B (fenêtres fixes) : PR-AUC au mieux 0,25 | Référence E7 (bloc entier) : F1 = 0,941")
    print("Résultats enregistrés dans results/iforest_sessions.json")


if __name__ == "__main__":
    main()