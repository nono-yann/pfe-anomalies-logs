"""
Détection d'anomalies en continu - pipeline complet :
Kafka -> découpage + Drain3 -> Elasticsearch (lignes)
      -> sessions d'inactivité par bloc + modèle E10 -> Elasticsearch + Parquet (jugements)

Lancement (depuis le PC, dans Git Bash) :
MSYS_NO_PATHCONV=1 docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.elasticsearch:elasticsearch-spark-30_2.12:8.13.4 \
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
MODELE = "/app/models/iforest_sessions_5min.joblib"
RETENTION_S = 24 * 3600
LANCEMENT = int(time.time())
CHECKPOINT_JUGEMENTS = f"/app/checkpoints/jugements-{LANCEMENT}"
CHECKPOINT_LOGS = f"/app/checkpoints/logs-{LANCEMENT}"
SORTIE_JUGEMENTS = "/app/results/streaming/jugements"

# Connexion à Elasticsearch (réseau Docker interne)
OPTIONS_ES = {
    "es.nodes": "elasticsearch",
    "es.port": "9200",
    "es.nodes.wan.only": "true",        # pas de découverte d'autres nœuds : on passe par cette adresse
    "es.mapping.id": "doc_id",          # identifiant du document -> réécriture idempotente
    "es.mapping.exclude": "doc_id",     # l'identifiant n'est pas stocké comme un champ
}

ENTETE = r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$"
BLOC = r"(blk_-?\d+)"
ALERTE = r"(?i)(exception|interrupted|error|fail|timeout|timed out|unexpected|reset by peer|cannot)"

spark = (
    SparkSession.builder.appName("pfe-detection-streaming")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def ecrire_es(df, index):
    """Écrit un DataFrame (déjà muni d'une colonne doc_id) dans un index Elasticsearch."""
    (df.write.format("org.elasticsearch.spark.sql")
       .options(**OPTIONS_ES)
       .mode("append")
       .save(index))


# ---------------------------------------------------------------- Drain3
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


# ---------------------------------------------------------------- Sessions par bloc
CHAMPS_ETAT = ["debut_bloc", "derniere", "n_lignes", "n_warn", "n_alertes",
               "n_sessions", "session_ouverte", "deja_signale", "niveau_max"]
SCHEMA_ETAT = StructType([StructField(c, LongType()) for c in CHAMPS_ETAT])

COLONNES_SORTIE = ["bloc", "session", "debut_bloc", "decision", "n_lignes", "n_warn",
                                      "n_alertes", "score", "anomalie", "premiere_alerte", "criticite", "notifier"]
SCHEMA_SORTIE = StructType([
    StructField("bloc", StringType()), StructField("session", IntegerType()),
    StructField("debut_bloc", LongType()), StructField("decision", LongType()),
    StructField("n_lignes", LongType()), StructField("n_warn", LongType()),
    StructField("n_alertes", LongType()), StructField("score", DoubleType()),
    StructField("anomalie", BooleanType()), StructField("premiere_alerte", BooleanType()),
    StructField("criticite", StringType()), StructField("notifier", BooleanType()),
])


def charger_modele():
    """Charge le modèle UNE fois par processus Python du worker (et non une fois par bloc)."""
    cache = sys.modules.setdefault("_pfe_cache", types.ModuleType("_pfe_cache"))
    if not hasattr(cache, "paquet"):
        import joblib
        paquet = joblib.load(MODELE)
        paquet["modele"].n_jobs = 1
        cache.paquet = paquet
    return cache.paquet


NIVEAUX = {"NORMAL": 0, "A_SURVEILLER": 1, "CRITIQUE": 2}


def juger(bloc, e, paquet, sorties):
    """Applique le modèle E10 aux cumuls du bloc et ajoute un jugement à la sortie."""
    x = np.array([[e[f] for f in paquet["features"]]], dtype=float)
    score = float(-paquet["modele"].score_samples(x)[0])
    anomalie = score >= paquet["seuil"]
    # E12 : avec WARN ou exception, précision 1,000 ; sans, 0,962. Le score n'entre pas en compte.
    signal_erreur = e["n_warn"] > 0 or e["n_alertes"] > 0
    criticite = ("CRITIQUE" if signal_erreur else "A_SURVEILLER") if anomalie else "NORMAL"
    # US19 : on ne notifie que si le niveau du bloc MONTE (jamais deux fois au même niveau)
    niveau = NIVEAUX[criticite]
    notifier = niveau > e["niveau_max"]
    sorties.append({
        "bloc": bloc, "session": int(e["n_sessions"]), "debut_bloc": int(e["debut_bloc"]),
        "decision": int(e["derniere"] + paquet["delai_s"]),
        "n_lignes": int(e["n_lignes"]), "n_warn": int(e["n_warn"]), "n_alertes": int(e["n_alertes"]),
        "score": score, "anomalie": bool(anomalie),
        "premiere_alerte": bool(anomalie and not e["deja_signale"]),
        "criticite": criticite, "notifier": bool(notifier),
    })
    if anomalie:
        e["deja_signale"] = 1
    e["niveau_max"] = max(e["niveau_max"], niveau)


def suivre_bloc(cle, paquets, etat):
    """Appelée par Spark pour UN bloc : avec ses nouvelles lignes, ou seule quand son délai a expiré."""
    paquet = charger_modele()
    delai = paquet["delai_s"]
    bloc = cle[0]
    sorties = []
    e = dict(zip(CHAMPS_ETAT, etat.get)) if etat.exists else None

    if etat.hasTimedOut:
        if e["session_ouverte"]:
            juger(bloc, e, paquet, sorties)
            e["session_ouverte"] = 0
            etat.update(tuple(int(e[c]) for c in CHAMPS_ETAT))
            etat.setTimeoutTimestamp((e["derniere"] + RETENTION_S) * 1000)
        else:
            etat.remove()
    else:
        lignes = pd.concat(list(paquets)).sort_values("ts")
        for ts, w, a in zip(lignes["ts"], lignes["est_warn"], lignes["est_alerte"]):
            ts = int(ts)
            if e is None:
                e = dict.fromkeys(CHAMPS_ETAT, 0)
                e["debut_bloc"] = e["derniere"] = ts
            elif e["session_ouverte"] and ts - e["derniere"] > delai:
                juger(bloc, e, paquet, sorties)
                e["session_ouverte"] = 0
            if not e["session_ouverte"]:
                e["n_sessions"] += 1
                e["session_ouverte"] = 1
            e["n_lignes"] += 1
            e["n_warn"] += int(w)
            e["n_alertes"] += int(a)
            e["derniere"] = max(e["derniere"], ts)
        etat.update(tuple(int(e[c]) for c in CHAMPS_ETAT))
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
    .option("maxOffsetsPerTrigger", 20000)
    .load()
)

# partition + offset : la position unique de chaque message dans Kafka -> identifiant des lignes
lignes = brut.select(
    F.regexp_replace(F.col("value").cast("string"), r"\s+$", "").alias("ligne"),
    "partition", "offset",
)

structure = (
    lignes.select(
        "partition", "offset",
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

# Flux 1 : les lignes enrichies de Drain3
schema_enrichi = StructType(structure.schema.fields + [StructField("template_id", IntegerType())])
enrichi = structure.mapInPandas(ajouter_template, schema=schema_enrichi)

# Flux 2 : les jugements par bloc
jugements = (
    structure.select("bloc", "t_evenement", F.col("t_evenement").cast("long").alias("ts"),
                     "est_warn", "est_alerte")
    .withWatermark("t_evenement", "1 minute")
    .groupBy("bloc")
    .applyInPandasWithState(suivre_bloc, outputStructType=SCHEMA_SORTIE, stateStructType=SCHEMA_ETAT,
                            outputMode="append", timeoutConf=GroupStateTimeout.EventTimeTimeout)
    .withColumn("debut_bloc", F.timestamp_seconds("debut_bloc"))
    .withColumn("decision", F.timestamp_seconds("decision"))
)


def ecrire_jugements(df, id_batch):
    """Jugements du micro-batch -> Parquet (E11) + Elasticsearch, puis résumé à l'écran."""
    df = df.withColumn("id_batch", F.lit(id_batch)).persist()
    df.write.mode("append").parquet(SORTIE_JUGEMENTS)
    ecrire_es(df.withColumn("doc_id", F.concat_ws("-", "bloc", F.col("session").cast("string"))),
              "hdfs-jugements")
    # US19 : les alertes dont le niveau monte partent dans le topic alertes-hdfs (clé = bloc)
    (df.filter("notifier")
       .select(F.col("bloc").alias("key"),
               F.to_json(F.struct("bloc", "criticite", "session", "decision", "n_lignes",
                                  "n_warn", "n_alertes", "score")).alias("value"))
       .write.format("kafka")
       .option("kafka.bootstrap.servers", SERVEUR_KAFKA)
       .option("topic", "alertes-hdfs")
       .save())
    n, n_anom = df.count(), df.filter("anomalie").count()
    print(f"=== Jugements, batch {id_batch} : {n} jugements, {n_anom} anomalies")
    df.unpersist()


def ecrire_logs(df, id_batch):
    """Lignes enrichies du micro-batch -> Elasticsearch."""
    df = df.withColumn("doc_id", F.concat_ws("-", F.col("partition").cast("string"),
                                             F.col("offset").cast("string")))
    ecrire_es(df.drop("partition", "offset"), "hdfs-logs")
    print(f"--- Lignes, batch {id_batch} : envoyées à Elasticsearch")


requete_jugements = (
    jugements.writeStream.foreachBatch(ecrire_jugements)
    .option("checkpointLocation", CHECKPOINT_JUGEMENTS)
    .trigger(processingTime="10 seconds")
    .start()
)
requete_logs = (
    enrichi.writeStream.foreachBatch(ecrire_logs)
    .option("checkpointLocation", CHECKPOINT_LOGS)
    .trigger(processingTime="10 seconds")
    .start()
)
spark.streams.awaitAnyTermination()     # tourne tant que les deux flux tournent