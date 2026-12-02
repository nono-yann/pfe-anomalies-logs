"""
E11 - Le streaming juge-t-il exactement comme le batch ?

Rejoue en batch les N premières lignes de HDFS.log avec la logique de E10 (jugements()) et le modèle
exporté à l'étape 50, puis compare session par session aux jugements produits par Spark Streaming.
Attention : ces lignes appartiennent à la période d'ENTRAÎNEMENT de E10 -> test de conformité,
pas d'évaluation des performances.

À lancer dans le conteneur Spark (même scikit-learn que le modèle) :
MSYS_NO_PATHCONV=1 docker exec -it -w /app/src/detection spark-master python3 comparer_streaming_batch.py
"""
import calendar
import json
import re
import time

import joblib
import pandas as pd

from baseline_iforest import RACINE, evaluer
from iforest_sessions import BLOCS, jugements

N_LIGNES = 300_000                     # ce que le producteur a envoyé dans logs-hdfs
MARGE_S = 120                          # on ignore la fin du flux, que le watermark n'a pas pu juger
ENTETE = re.compile(r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$")
BLOC = re.compile(r"(blk_-?\d+)")
ALERTE = re.compile(r"exception|interrupted|error|fail|timeout|timed out|unexpected|reset by peer|cannot",
                    re.IGNORECASE)
CLE = ["bloc", "session"]


def lignes_batch():
    """Les N premières lignes de HDFS.log, découpées comme dans le streaming."""
    lignes, rejets = [], 0
    with open(RACINE / "data" / "raw" / "HDFS.log", encoding="utf-8", errors="replace") as f:
        for i, brut in enumerate(f):
            if i >= N_LIGNES:
                break
            ligne = brut.rstrip()
            m, b = ENTETE.match(ligne), BLOC.search(ligne)
            if m is None or b is None:
                rejets += 1
                continue
            ts = calendar.timegm(time.strptime(m.group(1) + m.group(2), "%y%m%d%H%M%S"))
            lignes.append((b.group(1), ts, i, int(m.group(4) == "WARN"), int(bool(ALERTE.search(m.group(6))))))
    print(f"Lignes lues : {i + 1 if i < N_LIGNES else N_LIGNES} | sans en-tête ou sans bloc : {rejets}")
    df = pd.DataFrame(lignes, columns=["bloc", "ts", "ligne", "warn", "alerte"])
    df["bloc"] = df["bloc"].astype("category")
    return df.sort_values(["bloc", "ts", "ligne"], ignore_index=True)


def main():
    paquet = joblib.load(RACINE / "models" / "iforest_sessions_5min.joblib")
    df = lignes_batch()
    horizon = df["ts"].max() - 60 - MARGE_S        # dernier instant que le watermark a pu dépasser

    # --- Jugements batch (logique E10) + score du modèle exporté
    b = jugements(df, paquet["delai_s"]).reset_index(drop=True)
    b["bloc"] = df["bloc"].cat.categories[b["bloc"].to_numpy()]
    b["session"] = b.groupby("bloc").cumcount() + 1
    b["score"] = -paquet["modele"].score_samples(b[paquet["features"]].to_numpy(dtype=float))
    b["anomalie"] = b["score"] >= paquet["seuil"]
    b = b[b["decision"] <= horizon]

    # --- Jugements streaming
    s = pd.read_parquet(RACINE / "results" / "streaming" / "jugements")
    doublons = int(s.duplicated(CLE).sum())
    s["decision"] = (s["decision"] - pd.Timestamp("1970-01-01")).dt.total_seconds().astype("int64")
    s = s[s["decision"] <= horizon]

    # --- Comparaison session par session
    m = b.merge(s, on=CLE, how="outer", suffixes=("_b", "_s"), indicator=True)
    communs = m[m["_merge"] == "both"]
    memes_cumuls = ((communs["n_lignes_b"] == communs["n_lignes_s"]) & (communs["n_warn_b"] == communs["n_warn_s"])
                    & (communs["n_alertes_b"] == communs["n_alertes_s"]))
    meme_decision = communs["anomalie_b"] == communs["anomalie_s"]
    ecart_score = float((communs["score_b"] - communs["score_s"]).abs().max())

    blocs_b = set(b.loc[b["anomalie"], "bloc"])
    blocs_s = set(s.loc[s["anomalie"], "bloc"])

    # --- Pour information : comparaison aux étiquettes (période d'entraînement, donc optimiste)
    etiquettes = pd.read_parquet(BLOCS, columns=["Label"])["Label"]
    juges = pd.Series(sorted(set(s["bloc"])))
    y = (etiquettes.reindex(juges) == "Anomaly").astype(int).to_numpy()
    score_bloc = s.groupby("bloc")["score"].max().reindex(juges).to_numpy()
    pred = juges.isin(blocs_s).astype(int).to_numpy()
    metriques = evaluer(y, pred, score_bloc)

    resultat = {
        "lignes": N_LIGNES, "horizon_marge_s": MARGE_S,
        "sessions_batch": int(len(b)), "sessions_streaming": int(len(s)), "doublons_streaming": doublons,
        "sessions_communes": int(len(communs)),
        "seulement_batch": int((m["_merge"] == "left_only").sum()),
        "seulement_streaming": int((m["_merge"] == "right_only").sum()),
        "cumuls_identiques_pct": round(100 * float(memes_cumuls.mean()), 3),
        "decisions_identiques_pct": round(100 * float(meme_decision.mean()), 3),
        "ecart_score_max": ecart_score,
        "blocs_signales_batch": len(blocs_b), "blocs_signales_streaming": len(blocs_s),
        "blocs_signales_communs": len(blocs_b & blocs_s),
        "etiquettes_periode_entrainement": {k: round(float(v), 3) for k, v in metriques.items()},
    }
    (RACINE / "results" / "e11_streaming_vs_batch.json").write_text(
        json.dumps(resultat, indent=2, ensure_ascii=False), encoding="utf-8")
    for k, v in resultat.items():
        print(f"{k:<32} {v}")

    # Les éventuelles différences, pour comprendre d'où elles viennent
    diff = communs[~memes_cumuls | ~meme_decision]
    if len(diff):
        print("\nSessions différentes (5 premières) :")
        print(diff[CLE + ["n_lignes_b", "n_lignes_s", "n_alertes_b", "n_alertes_s", "anomalie_b", "anomalie_s"]]
              .head().to_string(index=False))
    seul_b = m[m["_merge"] == "left_only"]
    if len(seul_b):
        print("\nSessions jugées seulement en batch (5 premières) :")
        print(seul_b[CLE + ["n_lignes_b", "decision_b"]].head().to_string(index=False))


if __name__ == "__main__":
    main()