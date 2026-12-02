"""
Détection d'anomalies en continu - partie 2b : marqueurs par ligne + template Drain3.

Lancement (depuis le PC, dans Git Bash) :
MSYS_NO_PATHCONV=1 docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /app/src/streaming/stream_detection.py
"""
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StructField, StructType

SERVEUR_KAFKA = "kafka:29092"
TOPIC = "logs-raw"
ETAT_DRAIN = "/app/models/drain3_state.bin"   # appris en batch sur HDFS complet (E4)

ENTETE = r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$"
BLOC = r"(blk_-?\d+)"
ALERTE = r"(?i)(exception|interrupted|error|fail|timeout|timed out|unexpected|reset by peer|cannot)"

spark = (
    SparkSession.builder.appName("pfe-detection-streaming")
    # 200 partitions par défaut après un regroupement : bien trop pour 2 cœurs et des micro-batchs
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def ajouter_template(iterateur):
    """Exécutée sur le worker : reconnaît le template Drain3 de chaque ligne, sans modifier le modèle."""
    from drain3 import TemplateMiner
    from drain3.file_persistence import FilePersistence
    from drain3.masking import MaskingInstruction
    from drain3.template_miner_config import TemplateMinerConfig

    # Configuration IDENTIQUE à creer_miner() dans src/parsing/parse_drain3.py
    config = TemplateMinerConfig()
    config.drain_sim_th = 0.4
    config.drain_depth = 4
    config.profiling_enabled = False
    config.masking_instructions = [
        MaskingInstruction(r"blk_-?\d+", "BLK"),
        MaskingInstruction(r"/?\d{1,3}(\.\d{1,3}){3}(:\d+)?", "IP"),
        MaskingInstruction(r"(?<![A-Za-z_])-?\d+(?![A-Za-z_])", "NUM"),
    ]
    miner = TemplateMiner(FilePersistence(ETAT_DRAIN), config)   # charge l'état appris

    for paquet in iterateur:                 # paquet = un morceau du micro-batch, en pandas
        ids = []
        for contenu in paquet["contenu"]:
            groupe = miner.match(contenu)    # reconnaissance seule : aucun apprentissage
            ids.append(groupe.cluster_id if groupe is not None else -1)
        paquet["template_id"] = pd.Series(ids, dtype="int32", index=paquet.index)
        yield paquet


# 1. Source Kafka
brut = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", SERVEUR_KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 2000)
    .load()
)

# 2. Octets -> texte, sans espaces ni retours chariot de fin
lignes = brut.select(
    F.regexp_replace(F.col("value").cast("string"), r"\s+$", "").alias("ligne"),
    "offset",
)

# 3. Découpage + marqueurs par ligne
structure = (
    lignes.select(
        "offset",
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

# 4. Ajout du template Drain3 (code Python exécuté sur le worker, par paquets pandas)
schema_enrichi = StructType(structure.schema.fields + [StructField("template_id", IntegerType())])
enrichi = structure.mapInPandas(ajouter_template, schema=schema_enrichi)

# 5. Sortie de test : nombre de lignes par template, CUMULÉ depuis le début du flux
comptage = enrichi.groupBy("template_id").count().orderBy(F.desc("count"))
requete = (
    comptage.writeStream.outputMode("complete")   # complete = on réaffiche tout le tableau à chaque batch
    .format("console")
    .option("truncate", False)
    .option("numRows", 50)
    .trigger(processingTime="10 seconds")
    .start()
)
requete.awaitTermination()