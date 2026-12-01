"""
US12 - Test de l'environnement Spark : calcul distribué, bibliothèques sur le worker, lecture Kafka.

Lancement (depuis Git Bash, à la racine du projet) :
    MSYS_NO_PATHCONV=1 docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        /app/src/streaming/test_spark.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import udf

spark = SparkSession.builder.appName("test-environnement").getOrCreate()
spark.sparkContext.setLogLevel("WARN")   # moins de messages techniques à l'écran

# 1. Calcul distribué : somme des nombres de 0 à 999 999 (résultat attendu : 499 999 500 000)
somme = spark.range(0, 1_000_000).selectExpr("sum(id)").first()[0]
print(f"\n[1] Calcul distribué : somme = {somme:,}")


# 2. Fonction Python exécutée SUR LE WORKER : quelles versions y voit-elle ?
@udf("string")
def versions_sur_le_worker(_):
    import platform
    import socket

    import sklearn
    return f"machine={socket.gethostname()} python={platform.python_version()} sklearn={sklearn.__version__}"


print("[2] Bibliothèques sur le worker :",
      spark.range(1).select(versions_sur_le_worker("id")).first()[0])

# 3. Lecture du topic Kafka « logs-raw » en mode batch (une seule fois, du début à la fin)
logs = (spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")   # guichet interne : Spark est dans un conteneur
        .option("subscribe", "logs-raw")
        .option("startingOffsets", "earliest")
        .load())
print(f"[3] Messages lus dans Kafka : {logs.count():,}")
logs.selectExpr("CAST(key AS STRING) AS bloc", "CAST(value AS STRING) AS ligne", "partition") \
    .show(3, truncate=90)

spark.stop()