from pyspark.sql import SparkSession
from pyspark.sql.types import *
import time

# ===============================
# 1. Création de la session Spark
# ===============================

spark = (
    SparkSession.builder
    .appName("InduTech_Export_Analysis")
    .master("local[*]")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.executor.memory", "2g")
    .config("spark.driver.memory", "2g")

    # --- FIX WINDOWS : désactiver Hadoop local ---
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
    .config("spark.hadoop.fs.file.impl.disable.cache", "true")

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("🔥 Spark lancé avec succès !")

# ===============================
# 2. Lecture du topic Redpanda
# ===============================

df_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:19092")
    .option("subscribe", "results_stream")
    .option("startingOffsets", "latest")
    .load()
)

# Kafka → string
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_str")

# ===============================
# 3. Exemple d’analyse simple
# ===============================

# Nombre de tickets par type
df_counts = (
    df_parsed.groupBy("json_str")
    .count()
)

# ===============================
# 4. Export en temps réel (micro-batch)
# ===============================

EXPORT_DIR = "D:/projet_9/exo_2/export"

print(f"📁 Export des données vers : {EXPORT_DIR}")

# --- EXPORT EN JSON ---
json_query = (
    df_parsed.writeStream
    .format("json")
    .option("path", f"{EXPORT_DIR}/json")
    .option("checkpointLocation", f"{EXPORT_DIR}/checkpoint_json")
    .trigger(processingTime="10 seconds")
    .start()
)

# --- EXPORT EN CSV ---
csv_query = (
    df_parsed.writeStream
    .format("csv")
    .option("path", f"{EXPORT_DIR}/csv")
    .option("checkpointLocation", f"{EXPORT_DIR}/checkpoint_csv")
    .option("header", "true")
    .trigger(processingTime="10 seconds")
    .start()
)

# --- EXPORT PARQUET ---
pq_query = (
    df_parsed.writeStream
    .format("parquet")
    .option("path", f"{EXPORT_DIR}/parquet")
    .option("checkpointLocation", f"{EXPORT_DIR}/checkpoint_parquet")
    .trigger(processingTime="10 seconds")
    .start()
)

print("🚀 Export en cours... (Ctrl + C pour arrêter)\n")

# ===============================
# 5. Garder le flux actif
# ===============================
try:
    json_query.awaitTermination()
    csv_query.awaitTermination()
    pq_query.awaitTermination()
except KeyboardInterrupt:
    print("\n🛑 Arrêt manuel du stream...")
