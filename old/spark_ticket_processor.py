"""
Traitement en streaming des tickets clients avec PySpark
Lit depuis Redpanda, transforme et analyse les données
"""

import os
import sys
from pathlib import Path

# Configuration Hadoop pour Windows
hadoop_home = Path("./hadoop").absolute()
if hadoop_home.exists():
    os.environ['HADOOP_HOME'] = str(hadoop_home)
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, window, count, expr,
    when, current_timestamp, lit, udf
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)
import time

# Configuration
REDPANDA_BROKER = 'localhost:19092'
TOPIC_NAME = 'client_tickets'
CHECKPOINT_DIR = './checkpoints/tickets'


def creer_spark_session():
    """
    Crée et configure la session Spark avec support Kafka
    """
    spark = SparkSession.builder \
        .appName("InduTech_Ticket_Processing") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR) \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.streaming.kafka.maxRatePerPartition", "100") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "2g") \
        .master("local[*]") \
        .getOrCreate()
    
    # Réduire les logs pour plus de clarté
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def definir_schema():
    """
    Définit le schéma des tickets
    """
    schema = StructType([
        StructField("ticket_id", StringType(), False),
        StructField("client_id", StringType(), False),
        StructField("date_creation", StringType(), False),
        StructField("demande", StringType(), False),
        StructField("type_demande", StringType(), False),
        StructField("priorite", StringType(), False)
    ])
    return schema


def assigner_equipe_support(type_demande):
    """
    Assigne une équipe de support en fonction du type de demande
    """
    equipes = {
        'Question technique': 'Équipe Technique',
        'Support produit': 'Équipe Technique',
        'Réclamation': 'Équipe Service Client',
        'Retour produit': 'Équipe Logistique',
        'Facturation': 'Équipe Comptabilité',
        'Demande d\'information': 'Équipe Service Client',
        'Modification commande': 'Équipe Ventes'
    }
    return equipes.get(type_demande, 'Équipe Générale')


def lire_stream_redpanda(spark, schema):
    """
    Lit le stream depuis Redpanda
    """
    try:
        df_raw = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", REDPANDA_BROKER) \
            .option("subscribe", TOPIC_NAME) \
            .option("startingOffsets", "earliest") \
            .option("failOnDataLoss", "false") \
            .option("maxOffsetsPerTrigger", "100") \
            .load()
        
        # Parser le JSON
        df_parsed = df_raw.select(
            col("key").cast("string").alias("ticket_key"),
            from_json(col("value").cast("string"), schema).alias("data"),
            col("timestamp").alias("kafka_timestamp"),
            col("partition"),
            col("offset")
        ).select(
            "ticket_key",
            "data.*",
            "kafka_timestamp",
            "partition",
            "offset"
        )
        
        print("✓ Stream Redpanda connecté avec succès")
        return df_parsed
        
    except Exception as e:
        print(f"✗ Erreur lors de la lecture du stream: {e}")
        raise


def transformer_donnees(df):
    """
    Applique les transformations sur les données
    """
    # UDF pour assigner l'équipe
    from pyspark.sql.types import StringType
    assigner_equipe_udf = udf(assigner_equipe_support, StringType())
    
    df_transformed = df \
        .withColumn("date_creation_ts", to_timestamp(col("date_creation"))) \
        .withColumn("equipe_assignee", assigner_equipe_udf(col("type_demande"))) \
        .withColumn("score_priorite", 
            when(col("priorite") == "Critique", 4)
            .when(col("priorite") == "Haute", 3)
            .when(col("priorite") == "Moyenne", 2)
            .otherwise(1)
        ) \
        .withColumn("traitement_timestamp", current_timestamp())
    
    print("✓ Transformations appliquées")
    return df_transformed


def analyser_par_type(df):
    """
    Agrégation: Nombre de tickets par type de demande
    """
    agg_type = df \
        .groupBy("type_demande", "equipe_assignee") \
        .agg(
            count("*").alias("nombre_tickets"),
            expr("avg(score_priorite)").alias("priorite_moyenne")
        ) \
        .orderBy(col("nombre_tickets").desc())
    
    return agg_type


def analyser_par_priorite(df):
    """
    Agrégation: Nombre de tickets par priorité
    """
    agg_priorite = df \
        .groupBy("priorite") \
        .agg(count("*").alias("nombre_tickets")) \
        .orderBy(
            when(col("priorite") == "Critique", 1)
            .when(col("priorite") == "Haute", 2)
            .when(col("priorite") == "Moyenne", 3)
            .otherwise(4)
        )
    
    return agg_priorite


def analyser_par_equipe(df):
    """
    Agrégation: Charge de travail par équipe
    """
    agg_equipe = df \
        .groupBy("equipe_assignee") \
        .agg(
            count("*").alias("nombre_tickets"),
            expr("sum(CASE WHEN priorite = 'Critique' THEN 1 ELSE 0 END)").alias("tickets_critiques"),
            expr("sum(CASE WHEN priorite = 'Haute' THEN 1 ELSE 0 END)").alias("tickets_haute_priorite")
        ) \
        .orderBy(col("nombre_tickets").desc())
    
    return agg_equipe


def analyser_fenetre_temps(df):
    """
    Agrégation: Tickets par fenêtre de temps (5 minutes)
    """
    agg_temps = df \
        .withWatermark("date_creation_ts", "10 minutes") \
        .groupBy(
            window(col("date_creation_ts"), "5 minutes"),
            "priorite"
        ) \
        .agg(count("*").alias("nombre_tickets")) \
        .orderBy(col("window").desc())
    
    return agg_temps


def afficher_console(df, nom_query, mode="complete"):
    """
    Affiche les résultats dans la console
    """
    query = df \
        .writeStream \
        .outputMode(mode) \
        .format("console") \
        .option("truncate", False) \
        .option("numRows", 50) \
        .queryName(nom_query) \
        .trigger(processingTime='10 seconds') \
        .start()
    
    return query


def sauvegarder_en_memoire(df, nom_table, mode="complete"):
    """
    Sauvegarde les résultats en mémoire pour analyse SQL
    """
    query = df \
        .writeStream \
        .outputMode(mode) \
        .format("memory") \
        .queryName(nom_table) \
        .trigger(processingTime='10 seconds') \
        .start()
    
    return query


def main():
    """
    Fonction principale du traitement streaming
    """
    print("="*70)
    print(" Traitement Streaming des Tickets avec PySpark - InduTech")
    print("="*70)
    
    # Étape 1: Créer la session Spark
    print("\n[1/5] Création de la session Spark...")
    spark = creer_spark_session()
    print(f"✓ Spark version: {spark.version}")
    
    # Étape 2: Définir le schéma
    print("\n[2/5] Définition du schéma des données...")
    schema = definir_schema()
    
    # Étape 3: Lire le stream
    print("\n[3/5] Connexion au stream Redpanda...")
    df_stream = lire_stream_redpanda(spark, schema)
    
    # Étape 4: Transformer les données
    print("\n[4/5] Application des transformations...")
    df_transformed = transformer_donnees(df_stream)
    
    # Étape 5: Analyses et agrégations
    print("\n[5/5] Configuration des analyses...")
    
    # Analyse 1: Par type de demande
    agg_type = analyser_par_type(df_transformed)
    query1 = sauvegarder_en_memoire(agg_type, "tickets_par_type")
    
    # Analyse 2: Par priorité
    agg_priorite = analyser_par_priorite(df_transformed)
    query2 = sauvegarder_en_memoire(agg_priorite, "tickets_par_priorite")
    
    # Analyse 3: Par équipe
    agg_equipe = analyser_par_equipe(df_transformed)
    query3 = sauvegarder_en_memoire(agg_equipe, "charge_par_equipe")
    
    # Analyse 4: Fenêtre temporelle
    agg_temps = analyser_fenetre_temps(df_transformed)
    query4 = sauvegarder_en_memoire(agg_temps, "tickets_par_fenetre", mode="append")
    
    # Affichage des données transformées
    query5 = afficher_console(
        df_transformed.select(
            "ticket_id", "client_id", "type_demande", 
            "priorite", "equipe_assignee", "score_priorite"
        ),
        "tickets_transformes",
        mode="append"
    )
    
    print("\n" + "="*70)
    print(" 🚀 Streaming démarré avec succès!")
    print("="*70)
    print("\n📊 Analyses disponibles:")
    print("  • tickets_par_type       : Répartition par type de demande")
    print("  • tickets_par_priorite   : Répartition par priorité")
    print("  • charge_par_equipe      : Charge de travail par équipe")
    print("  • tickets_par_fenetre    : Évolution temporelle (fenêtres 5 min)")
    print("\n⏱️  Intervalle de traitement : 10 secondes")
    print("\n💡 Conseil: Ouvrez une autre console et lancez 'ticket_producer.py'")
    print("          pour générer plus de tickets en temps réel!")
    print("\n⚠️  Appuyez sur Ctrl+C pour arrêter le traitement\n")
    
    # Menu interactif
    try:
        time.sleep(15)  # Attendre le premier batch
        
        while True:
            print("\n" + "="*70)
            print(" MENU INTERACTIF")
            print("="*70)
            print("  1. Afficher les tickets par type")
            print("  2. Afficher les tickets par priorité")
            print("  3. Afficher la charge par équipe")
            print("  4. Afficher les statistiques temporelles")
            print("  5. Continuer le traitement en arrière-plan")
            print("  0. Arrêter le traitement")
            
            choix = input("\nVotre choix: ").strip()
            
            if choix == '1':
                print("\n📊 TICKETS PAR TYPE DE DEMANDE:")
                spark.sql("SELECT * FROM tickets_par_type").show(truncate=False)
                
            elif choix == '2':
                print("\n🎯 TICKETS PAR PRIORITÉ:")
                spark.sql("SELECT * FROM tickets_par_priorite").show(truncate=False)
                
            elif choix == '3':
                print("\n👥 CHARGE PAR ÉQUIPE:")
                spark.sql("SELECT * FROM charge_par_equipe").show(truncate=False)
                
            elif choix == '4':
                print("\n⏰ ÉVOLUTION TEMPORELLE:")
                spark.sql("SELECT * FROM tickets_par_fenetre ORDER BY window DESC LIMIT 20").show(truncate=False)
                
            elif choix == '5':
                print("\n⏳ Traitement en cours en arrière-plan...")
                print("   Appuyez sur Ctrl+C pour arrêter")
                spark.streams.awaitAnyTermination()
                
            elif choix == '0':
                print("\n🛑 Arrêt du traitement...")
                break
            
            else:
                print("\n⚠️  Choix invalide")
            
            time.sleep(2)
    
    except KeyboardInterrupt:
        print("\n\n⚠️  Interruption détectée")
    
    finally:
        print("\n🛑 Arrêt de tous les streams...")
        for query in spark.streams.active:
            query.stop()
        spark.stop()
        print("✓ Traitement terminé proprement")


if __name__ == "__main__":
    main()