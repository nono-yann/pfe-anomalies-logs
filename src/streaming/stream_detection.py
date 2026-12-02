"""
Détection d'anomalies en continu - partie 3 : sessions d'inactivité par bloc et jugement par le modèle E10.

Lancement (depuis le PC, dans Git Bash) :
MSYS_NO_PATHCONV=1 docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /app/src/streaming/stream_detection.py
"""
import sys
import time
import types

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType)

SERVEUR_KAFKA = "kafka:29092"
TOPIC = "logs-hdfs"
ETAT_DRAIN = "/app/models/drain3_state.bin"
MODELE = "/app/models/iforest_sessions_5min.joblib"   # modèle + seuil + features (étape 50)
RETENTION_S = 24 * 3600        # on oublie un bloc 24 h après sa dernière ligne
# Nouveau dossier à chaque lancement : le test repart du début du topic.
# En production, on garderait un chemin fixe pour reprendre là où on s'était arrêté après une panne.
CHECKPOINT = f"/app/checkpoints/sessions-{int(time.time())}"

ENTETE = r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$"
BLOC = r"(blk_-?\d+)"
ALERTE = r"(?i)(exception|interrupted|error|fail|timeout|timed out|unexpected|reset by peer|cannot)"

spark = (
    SparkSession.builder.appName("pfe-detection-streaming")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------- Drain3 (partie 2b, servira pour Kibana)
def ajouter_template(iterateur):
    """Exécutée sur le worker : reconnaît le template Drain3 de chaque ligne, sans modifier le modèle."""
    from drain3 import TemplateMiner
    from drain3.file_persistence import FilePersistence
    from drain3.masking import MaskingInstruction
    from drain3.template_miner_config import TemplateMinerConfig

    config = TemplateMinerConfig()
    config.drain_sim_th = 0.4
    config.drain_depth = 4
    config.profiling_enabled = False
    config.masking_instructions = [
        MaskingInstruction(r"blk_-?\d+", "BLK"),
        MaskingInstruction(r"/?\d{1,3}(\.\d{1,3}){3}(:\d+)?", "IP"),
        MaskingInstruction(r"(?<![A-Za-z_])-?\d+(?![A-Za-z_])", "NUM"),
    ]
    miner = TemplateMiner(FilePersistence(ETAT_DRAIN), config)
    for paquet in iterateur:
        ids = [g.cluster_id if (g := miner.match(c)) is not None else -1 for c in paquet["contenu"]]
        paquet["template_id"] = pd.Series(ids, dtype="int32", index=paquet.index)
        yield paquet


# ---------------------------------------------------------------- Sessions par bloc (partie 3)
CHAMPS_ETAT = ["debut_bloc", "derniere", "n_lignes", "n_warn", "n_alertes",
               "n_sessions", "session_ouverte", "deja_signale"]
SCHEMA_ETAT = StructType([StructField(c, LongType()) for c in CHAMPS_ETAT])

COLONNES_SORTIE = ["bloc", "session", "debut_bloc", "decision", "n_lignes", "n_warn",
                   "n_alertes", "score", "anomalie", "premiere_alerte"]
SCHEMA_SORTIE = StructType([
    StructField("bloc", StringType()), StructField("session", IntegerType()),
    StructField("debut_bloc", LongType()), StructField("decision", LongType()),
    StructField("n_lignes", LongType()), StructField("n_warn", LongType()),
    StructField("n_alertes", LongType()), StructField("score", DoubleType()),
    StructField("anomalie", BooleanType()), StructField("premiere_alerte", BooleanType()),
])


def charger_modele():
    """Charge le modèle UNE fois par processus Python du worker (et non une fois par bloc)."""
    cache = sys.modules.setdefault("_pfe_cache", types.ModuleType("_pfe_cache"))
    if not hasattr(cache, "paquet"):
        import joblib
        paquet = joblib.load(MODELE)
        paquet["modele"].n_jobs = 1      # pas de parallélisme interne : on score une session à la fois
        cache.paquet = paquet
    return cache.paquet


def juger(bloc, e, paquet, sorties):
    """Applique le modèle E10 aux cumuls du bloc et ajoute un jugement à la sortie."""
    x = np.array([[e[f] for f in paquet["features"]]], dtype=float)
    score = float(-paquet["modele"].score_samples(x)[0])
    anomalie = score >= paquet["seuil"]
    sorties.append({
        "bloc": bloc, "session": int(e["n_sessions"]), "debut_bloc": int(e["debut_bloc"]),
        "decision": int(e["derniere"] + paquet["delai_s"]),   # comme E10 : X après la dernière ligne
        "n_lignes": int(e["n_lignes"]), "n_warn": int(e["n_warn"]), "n_alertes": int(e["n_alertes"]),
        "score": score, "anomalie": bool(anomalie),
        "premiere_alerte": bool(anomalie and not e["deja_signale"]),
    })
    if anomalie:
        e["deja_signale"] = 1


def suivre_bloc(cle, paquets, etat):
    """Appelée par Spark pour UN bloc : avec ses nouvelles lignes, ou seule quand son délai a expiré."""
    paquet = charger_modele()
    delai = paquet["delai_s"]
    bloc = cle[0]
    sorties = []
    e = dict(zip(CHAMPS_ETAT, etat.get)) if etat.exists else None

    if etat.hasTimedOut:
        if e["session_ouverte"]:
            # 5 min de silence (en temps des logs) : on juge la session qui vient de se fermer
            juger(bloc, e, paquet, sorties)
            e["session_ouverte"] = 0
            etat.update(tuple(int(e[c]) for c in CHAMPS_ETAT))
            etat.setTimeoutTimestamp((e["derniere"] + RETENTION_S) * 1000)
        else:
            etat.remove()                      # 24 h sans nouvelle ligne : on oublie le bloc
    else:
        lignes = pd.concat(list(paquets)).sort_values("ts")
        for ts, w, a in zip(lignes["ts"], lignes["est_warn"], lignes["est_alerte"]):
            ts = int(ts)
            if e is None:                      # premier signe de vie du bloc
                e = dict.fromkeys(CHAMPS_ETAT, 0)
                e["debut_bloc"] = e["derniere"] = ts
            elif e["session_ouverte"] and ts - e["derniere"] > delai:
                # trou de plus de 5 min DANS le batch : la session précédente est terminée
                juger(bloc, e, paquet, sorties)
                e["session_ouverte"] = 0
            if not e["session_ouverte"]:
                e["n_sessions"] += 1
                e["session_ouverte"] = 1
            e["n_lignes"] += 1                 # CUMUL depuis le début du bloc (comme E10)
            e["n_warn"] += int(w)
            e["n_alertes"] += int(a)
            e["derniere"] = max(e["derniere"], ts)
        etat.update(tuple(int(e[c]) for c in CHAMPS_ETAT))
        # Échéance = dernière ligne + 5 min (jamais avant le watermark actuel, sinon Spark refuse)
        echeance = max((e["derniere"] + delai) * 1000, etat.getCurrentWatermarkMs() + 1000)
        etat.setTimeoutTimestamp(echeance)

    if sorties:
        yield pd.DataFrame(sorties, columns=COLONNES_SORTIE)


# ---------------------------------------------------------------- Pipeline
brut = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", SERVEUR_KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 20000)    # 300 000 lignes en 15 micro-batchs environ
    .load()
)

lignes = brut.select(F.regexp_replace(F.col("value").cast("string"), r"\s+$", "").alias("ligne"))

structure = (
    lignes.select(
        F.to_timestamp(
            F.concat(F.regexp_extract("ligne", ENTETE, 1), F.regexp_extract("ligne", ENTETE, 2)),
            "yyMMddHHmmss",
        ).alias("t_evenement"),
        F.regexp_extract("ligne", ENTETE, 4).alias("niveau"),
        F.regexp_extract("ligne", ENTETE, 5).alias("composant"),
        F.regexp_extract("ligne", ENTETE, 6).alias("contenu"),
        F.regexp_extract("ligne", BLOC, 1).alias("bloc"),
    )
    .filter(F.col("bloc") != "")
    .withColumn("est_warn", (F.col("niveau") == "WARN").cast("int"))
    .withColumn("est_alerte", F.col("contenu").rlike(ALERTE).cast("int"))
)

# Flux par ligne enrichi de Drain3 : on l'enverra vers Elasticsearch à l'étape Kibana
schema_enrichi = StructType(structure.schema.fields + [StructField("template_id", IntegerType())])
enrichi = structure.mapInPandas(ajouter_template, schema=schema_enrichi)

# Flux des jugements par bloc
jugements = (
    structure.select("bloc", "t_evenement", F.col("t_evenement").cast("long").alias("ts"),
                     "est_warn", "est_alerte")
    .withWatermark("t_evenement", "1 minute")       # tolérance de 1 min pour les lignes en retard
    .groupBy("bloc")
    .applyInPandasWithState(suivre_bloc, outputStructType=SCHEMA_SORTIE, stateStructType=SCHEMA_ETAT,
                            outputMode="append", timeoutConf=GroupStateTimeout.EventTimeTimeout)
    .withColumn("debut_bloc", F.timestamp_seconds("debut_bloc"))
    .withColumn("decision", F.timestamp_seconds("decision"))
)


SORTIE_JUGEMENTS = "/app/results/streaming/jugements"


def afficher(df, id_batch):
    """Enregistre les jugements du micro-batch (pour E11) et affiche un résumé."""
    df.persist()
    df.withColumn("id_batch", F.lit(id_batch)).write.mode("append").parquet(SORTIE_JUGEMENTS)
    n, n_anom = df.count(), df.filter("anomalie").count()
    n_nouv = df.filter("premiere_alerte").count()
    print(f"\n=== Batch {id_batch} : {n} jugements, {n_anom} anomalies dont {n_nouv} nouveaux blocs signalés")
    if n_anom:
        (df.filter("anomalie").orderBy("decision")
           .select("bloc", "session", "decision", "n_lignes", "n_warn", "n_alertes", "score")
           .show(5, truncate=False))
    df.unpersist()


requete = (
    jugements.writeStream.foreachBatch(afficher)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="10 seconds")
    .start()
)
requete.awaitTermination()