"""
Détection d'anomalies en continu - partie 2a : marqueurs par ligne (WARN, alerte).

Lancement (depuis le PC, dans Git Bash) :
MSYS_NO_PATHCONV=1 docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /app/src/streaming/stream_detection.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SERVEUR_KAFKA = "kafka:29092"
TOPIC = "logs-raw"

ENTETE = r"^(\d{6}) (\d{6}) (\d+) (\w+) ([^:]+): (.*)$"
BLOC = r"(blk_-?\d+)"
# Même liste que ALERTE dans src/parsing/parse_drain3.py ; (?i) = insensible à la casse
ALERTE = r"(?i)(exception|interrupted|error|fail|timeout|timed out|unexpected|reset by peer|cannot)"

spark = SparkSession.builder.appName("pfe-detection-streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Source Kafka
brut = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", SERVEUR_KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 2000)
    .load()
)

# 2. Octets -> texte, avec suppression des espaces et retours chariot de fin
lignes = brut.select(
    F.regexp_replace(F.col("value").cast("string"), r"\s+$", "").alias("ligne"),
    "partition",
    "offset",
)

# 3. Découpage + marqueurs par ligne
structure = (
    lignes.select(
        "partition",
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
    .filter(F.col("bloc") != "")                      # une ligne sans bloc ne peut pas être rattachée
    .withColumn("est_warn", (F.col("niveau") == "WARN").cast("int"))
    .withColumn("est_alerte", F.col("contenu").rlike(ALERTE).cast("int"))
)

# 4. Sortie de test : on n'affiche que les lignes marquées, pour vérifier les marqueurs
requete = (
    structure.filter((F.col("est_warn") == 1) | (F.col("est_alerte") == 1))
    .select("offset", "t_evenement", "niveau", "est_warn", "est_alerte", "bloc", "contenu")
    .writeStream.format("console")
    .option("truncate", False)
    .option("numRows", 5)
    .trigger(processingTime="10 seconds")
    .start()
)
requete.awaitTermination()