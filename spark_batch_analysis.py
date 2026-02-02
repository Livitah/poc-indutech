"""
Analyse batch des tickets avec PySpark
Alternative au streaming pour analyse complète des données existantes
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, count, expr,
    when, avg, max, min, round as spark_round
)
from pyspark.sql.types import StructType, StructField, StringType
import json


# Configuration
REDPANDA_BROKER = 'localhost:19092'
TOPIC_NAME = 'client_tickets'


def creer_spark_session():
    """Crée la session Spark"""
    spark = SparkSession.builder \
        .appName("InduTech_Ticket_Batch_Analysis") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "2g") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def assigner_equipe_support(type_demande):
    """Assigne une équipe en fonction du type"""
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


def lire_donnees_batch(spark):
    """
    Lit toutes les données du topic en mode batch
    """
    schema = StructType([
        StructField("ticket_id", StringType(), False),
        StructField("client_id", StringType(), False),
        StructField("date_creation", StringType(), False),
        StructField("demande", StringType(), False),
        StructField("type_demande", StringType(), False),
        StructField("priorite", StringType(), False)
    ])
    
    # Lecture batch depuis Kafka
    df_raw = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", REDPANDA_BROKER) \
        .option("subscribe", TOPIC_NAME) \
        .option("startingOffsets", "earliest") \
        .option("endingOffsets", "latest") \
        .load()
    
    # Parser le JSON
    df_parsed = df_raw.select(
        col("key").cast("string").alias("ticket_key"),
        from_json(col("value").cast("string"), schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select("data.*", "kafka_timestamp")
    
    return df_parsed


def transformer_donnees(df, spark):
    """Applique les transformations"""
    from pyspark.sql.types import StringType
    from pyspark.sql.functions import udf
    
    assigner_equipe_udf = udf(assigner_equipe_support, StringType())
    
    df_transformed = df \
        .withColumn("date_creation_ts", to_timestamp(col("date_creation"))) \
        .withColumn("equipe_assignee", assigner_equipe_udf(col("type_demande"))) \
        .withColumn("score_priorite", 
            when(col("priorite") == "Critique", 4)
            .when(col("priorite") == "Haute", 3)
            .when(col("priorite") == "Moyenne", 2)
            .otherwise(1)
        )
    
    return df_transformed


def generer_rapport_complet(df):
    """Génère un rapport d'analyse complet"""
    print("\n" + "="*80)
    print(" RAPPORT D'ANALYSE COMPLET DES TICKETS")
    print("="*80)
    
    # Statistiques générales
    total_tickets = df.count()
    print(f"\n📊 STATISTIQUES GÉNÉRALES")
    print(f"{'='*80}")
    print(f"Nombre total de tickets: {total_tickets}")
    
    # Par type de demande
    print(f"\n📋 RÉPARTITION PAR TYPE DE DEMANDE")
    print(f"{'='*80}")
    df.groupBy("type_demande", "equipe_assignee") \
        .agg(
            count("*").alias("nombre"),
            spark_round(avg("score_priorite"), 2).alias("priorite_moy")
        ) \
        .orderBy(col("nombre").desc()) \
        .show(truncate=False)
    
    # Par priorité
    print(f"\n🎯 RÉPARTITION PAR PRIORITÉ")
    print(f"{'='*80}")
    df.groupBy("priorite") \
        .agg(
            count("*").alias("nombre"),
            spark_round((count("*") / total_tickets * 100), 1).alias("pourcentage")
        ) \
        .orderBy(
            when(col("priorite") == "Critique", 1)
            .when(col("priorite") == "Haute", 2)
            .when(col("priorite") == "Moyenne", 3)
            .otherwise(4)
        ) \
        .show(truncate=False)
    
    # Par équipe
    print(f"\n👥 CHARGE PAR ÉQUIPE DE SUPPORT")
    print(f"{'='*80}")
    df.groupBy("equipe_assignee") \
        .agg(
            count("*").alias("total_tickets"),
            expr("SUM(CASE WHEN priorite = 'Critique' THEN 1 ELSE 0 END)").alias("critiques"),
            expr("SUM(CASE WHEN priorite = 'Haute' THEN 1 ELSE 0 END)").alias("haute"),
            expr("SUM(CASE WHEN priorite = 'Moyenne' THEN 1 ELSE 0 END)").alias("moyenne"),
            expr("SUM(CASE WHEN priorite = 'Basse' THEN 1 ELSE 0 END)").alias("basse"),
            spark_round(avg("score_priorite"), 2).alias("score_moy")
        ) \
        .orderBy(col("total_tickets").desc()) \
        .show(truncate=False)
    
    # Clients avec le plus de tickets
    print(f"\n👤 TOP 10 CLIENTS (par nombre de tickets)")
    print(f"{'='*80}")
    df.groupBy("client_id") \
        .agg(
            count("*").alias("nombre_tickets"),
            expr("COLLECT_LIST(priorite)[0]").alias("exemple_priorite")
        ) \
        .orderBy(col("nombre_tickets").desc()) \
        .limit(10) \
        .show(truncate=False)
    
    # Recommandations
    print(f"\n💡 INSIGHTS ET RECOMMANDATIONS")
    print(f"{'='*80}")
    
    # Équipe la plus chargée
    equipe_plus_chargee = df.groupBy("equipe_assignee") \
        .agg(count("*").alias("nombre")) \
        .orderBy(col("nombre").desc()) \
        .first()
    
    print(f"✓ Équipe la plus sollicitée: {equipe_plus_chargee['equipe_assignee']}")
    print(f"  ({equipe_plus_chargee['nombre']} tickets)")
    
    # Proportion de tickets critiques
    tickets_critiques = df.filter(col("priorite") == "Critique").count()
    pct_critiques = (tickets_critiques / total_tickets * 100) if total_tickets > 0 else 0
    
    print(f"\n✓ Tickets critiques: {tickets_critiques} ({pct_critiques:.1f}%)")
    if pct_critiques > 10:
        print("  ⚠️  ATTENTION: Taux de tickets critiques élevé!")
        print("     → Considérer un renforcement des équipes de support")
    
    # Type de demande le plus fréquent
    type_plus_frequent = df.groupBy("type_demande") \
        .agg(count("*").alias("nombre")) \
        .orderBy(col("nombre").desc()) \
        .first()
    
    print(f"\n✓ Type de demande le plus fréquent: {type_plus_frequent['type_demande']}")
    print(f"  ({type_plus_frequent['nombre']} occurrences)")
    
    print("\n" + "="*80)


def sauvegarder_resultats(df, format_sortie="parquet"):
    """Sauvegarde les résultats transformés"""
    output_path = f"./output/tickets_transformed.{format_sortie}"
    
    try:
        if format_sortie == "parquet":
            df.write.mode("overwrite").parquet(output_path)
        elif format_sortie == "csv":
            df.write.mode("overwrite") \
                .option("header", "true") \
                .csv(output_path)
        elif format_sortie == "json":
            df.write.mode("overwrite").json(output_path)
        
        print(f"\n✓ Données sauvegardées: {output_path}")
        
    except Exception as e:
        print(f"\n✗ Erreur lors de la sauvegarde: {e}")


def main():
    """Fonction principale"""
    print("="*80)
    print(" Analyse Batch des Tickets avec PySpark - InduTech")
    print("="*80)
    
    # Créer la session Spark
    print("\n[1/4] Création de la session Spark...")
    spark = creer_spark_session()
    print(f"✓ Spark {spark.version} démarré")
    
    # Lire les données
    print("\n[2/4] Lecture des données depuis Redpanda...")
    try:
        df = lire_donnees_batch(spark)
        nb_tickets = df.count()
        print(f"✓ {nb_tickets} tickets chargés")
        
        if nb_tickets == 0:
            print("\n⚠️  Aucun ticket trouvé dans le topic!")
            print("   Lancez d'abord 'ticket_producer.py' pour générer des données")
            spark.stop()
            return
        
    except Exception as e:
        print(f"✗ Erreur lors de la lecture: {e}")
        spark.stop()
        return
    
    # Transformer
    print("\n[3/4] Application des transformations...")
    df_transformed = transformer_donnees(df, spark)
    print("✓ Transformations appliquées")
    
    # Analyser
    print("\n[4/4] Génération du rapport d'analyse...")
    generer_rapport_complet(df_transformed)
    
    # Sauvegarder (optionnel)
    reponse = input("\n💾 Voulez-vous sauvegarder les résultats? (o/n): ").strip().lower()
    if reponse == 'o':
        print("\nFormat de sortie:")
        print("  1. Parquet (recommandé, optimisé)")
        print("  2. CSV (compatible Excel)")
        print("  3. JSON")
        
        format_choix = input("Votre choix (1-3): ").strip()
        formats = {'1': 'parquet', '2': 'csv', '3': 'json'}
        format_sortie = formats.get(format_choix, 'parquet')
        
        sauvegarder_resultats(df_transformed, format_sortie)
    
    # Arrêter Spark
    print("\n✓ Analyse terminée")
    spark.stop()


if __name__ == "__main__":
    main()