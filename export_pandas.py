"""
Export des résultats d'analyse avec Pandas (compatible Windows)
Alternative simple sans dépendances Hadoop
"""

import os
import sys
from pathlib import Path
import json
from datetime import datetime
import pandas as pd
import time  # Import ajouté

# Configuration Hadoop pour Windows
hadoop_home = Path("./hadoop").absolute()
if hadoop_home.exists():
    os.environ['HADOOP_HOME'] = str(hadoop_home)

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, count, expr,
    when, avg, round as spark_round
)
from pyspark.sql.types import StructType, StructField, StringType


# Configuration
REDPANDA_BROKER = 'localhost:19092'
TOPIC_NAME = 'client_tickets'
OUTPUT_DIR = './exports_resultats'  # Nouveau dossier


def creer_spark_session():
    """Crée la session Spark"""
    spark = SparkSession.builder \
        .appName("InduTech_Export_Pandas") \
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


def lire_donnees(spark):
    """Lit et transforme les données"""
    schema = StructType([
        StructField("ticket_id", StringType(), False),
        StructField("client_id", StringType(), False),
        StructField("date_creation", StringType(), False),
        StructField("demande", StringType(), False),
        StructField("type_demande", StringType(), False),
        StructField("priorite", StringType(), False)
    ])
    
    # Retry logic pour la lecture batch
    max_retries = 5
    for attempt in range(max_retries):
        try:
            df_raw = spark.read \
                .format("kafka") \
                .option("kafka.bootstrap.servers", REDPANDA_BROKER) \
                .option("subscribe", TOPIC_NAME) \
                .option("startingOffsets", "earliest") \
                .option("endingOffsets", "latest") \
                .option("kafka.request.timeout.ms", "60000") \
                .option("kafka.session.timeout.ms", "60000") \
                .load()
            
            df_parsed = df_raw.select(
                from_json(col("value").cast("string"), schema).alias("data")
            ).select("data.*")
            
            # Transformations
            from pyspark.sql.functions import udf
            assigner_equipe_udf = udf(assigner_equipe_support, StringType())
            
            df_transformed = df_parsed \
                .withColumn("date_creation_ts", to_timestamp(col("date_creation"))) \
                .withColumn("equipe_assignee", assigner_equipe_udf(col("type_demande"))) \
                .withColumn("score_priorite", 
                    when(col("priorite") == "Critique", 4)
                    .when(col("priorite") == "Haute", 3)
                    .when(col("priorite") == "Moyenne", 2)
                    .otherwise(1)
                )
            
            return df_transformed
            
        except Exception as e:
            if attempt < max_retries - 1:
                wait_time = (attempt + 1) * 10
                print(f"⚠️  Tentative {attempt + 1}/{max_retries} échouée. Nouvelle tentative dans {wait_time}s...")
                time.sleep(wait_time)
            else:
                raise


def exporter_avec_pandas(df_spark, output_dir):
    """Exporte les DataFrames Spark vers fichiers avec Pandas"""
    
    print("\n[1/5] Export des tickets complets...")
    # Convertir Spark DataFrame en Pandas
    pdf_tickets = df_spark.toPandas()
    
    # CSV
    pdf_tickets.to_csv(f"{output_dir}/tickets_complets.csv", index=False, encoding='utf-8')
    print(f"  ✓ CSV: {output_dir}/tickets_complets.csv ({len(pdf_tickets)} lignes)")
    
    # JSON
    pdf_tickets.to_json(f"{output_dir}/tickets_complets.json", orient='records', indent=2, force_ascii=False)
    print(f"  ✓ JSON: {output_dir}/tickets_complets.json")
    
    # Excel (bonus)
    try:
        pdf_tickets.to_excel(f"{output_dir}/tickets_complets.xlsx", index=False, engine='openpyxl')
        print(f"  ✓ Excel: {output_dir}/tickets_complets.xlsx")
    except:
        print(f"  ⚠️  Excel: Installation requise (pip install openpyxl)")
    
    
    print("\n[2/5] Export des statistiques par type...")
    stats_type = df_spark.groupBy("type_demande", "equipe_assignee") \
        .agg(
            count("*").alias("nombre_tickets"),
            spark_round(avg("score_priorite"), 2).alias("priorite_moyenne"),
            expr("SUM(CASE WHEN priorite = 'Critique' THEN 1 ELSE 0 END)").alias("nb_critiques"),
            expr("SUM(CASE WHEN priorite = 'Haute' THEN 1 ELSE 0 END)").alias("nb_haute"),
            expr("SUM(CASE WHEN priorite = 'Moyenne' THEN 1 ELSE 0 END)").alias("nb_moyenne"),
            expr("SUM(CASE WHEN priorite = 'Basse' THEN 1 ELSE 0 END)").alias("nb_basse")
        ) \
        .orderBy(col("nombre_tickets").desc())
    
    pdf_stats_type = stats_type.toPandas()
    pdf_stats_type.to_csv(f"{output_dir}/stats_par_type.csv", index=False, encoding='utf-8')
    pdf_stats_type.to_json(f"{output_dir}/stats_par_type.json", orient='records', indent=2, force_ascii=False)
    print(f"  ✓ Exporté: stats_par_type.csv / .json")
    
    
    print("\n[3/5] Export des statistiques par priorité...")
    total_tickets = df_spark.count()
    stats_priorite = df_spark.groupBy("priorite") \
        .agg(count("*").alias("nombre_tickets")) \
        .withColumn("pourcentage", spark_round((col("nombre_tickets") / total_tickets * 100), 2)) \
        .orderBy(
            when(col("priorite") == "Critique", 1)
            .when(col("priorite") == "Haute", 2)
            .when(col("priorite") == "Moyenne", 3)
            .otherwise(4)
        )
    
    pdf_stats_priorite = stats_priorite.toPandas()
    pdf_stats_priorite.to_csv(f"{output_dir}/stats_par_priorite.csv", index=False, encoding='utf-8')
    pdf_stats_priorite.to_json(f"{output_dir}/stats_par_priorite.json", orient='records', indent=2, force_ascii=False)
    print(f"  ✓ Exporté: stats_par_priorite.csv / .json")
    
    
    print("\n[4/5] Export de la charge par équipe...")
    charge_equipes = df_spark.groupBy("equipe_assignee") \
        .agg(
            count("*").alias("total_tickets"),
            expr("SUM(CASE WHEN priorite = 'Critique' THEN 1 ELSE 0 END)").alias("tickets_critiques"),
            expr("SUM(CASE WHEN priorite = 'Haute' THEN 1 ELSE 0 END)").alias("tickets_haute"),
            expr("SUM(CASE WHEN priorite = 'Moyenne' THEN 1 ELSE 0 END)").alias("tickets_moyenne"),
            expr("SUM(CASE WHEN priorite = 'Basse' THEN 1 ELSE 0 END)").alias("tickets_basse"),
            spark_round(avg("score_priorite"), 2).alias("score_moyen")
        ) \
        .orderBy(col("total_tickets").desc())
    
    pdf_charge_equipes = charge_equipes.toPandas()
    pdf_charge_equipes.to_csv(f"{output_dir}/charge_equipes.csv", index=False, encoding='utf-8')
    pdf_charge_equipes.to_json(f"{output_dir}/charge_equipes.json", orient='records', indent=2, force_ascii=False)
    print(f"  ✓ Exporté: charge_equipes.csv / .json")
    
    
    print("\n[5/5] Export du top clients...")
    top_clients = df_spark.groupBy("client_id") \
        .agg(count("*").alias("nombre_tickets")) \
        .orderBy(col("nombre_tickets").desc()) \
        .limit(20)
    
    pdf_top_clients = top_clients.toPandas()
    pdf_top_clients.to_csv(f"{output_dir}/top_clients.csv", index=False, encoding='utf-8')
    pdf_top_clients.to_json(f"{output_dir}/top_clients.json", orient='records', indent=2, force_ascii=False)
    print(f"  ✓ Exporté: top_clients.csv / .json")
    
    
    print("\n[Bonus] Génération du rapport synthétique...")
    rapport = {
        "metadata": {
            "date_generation": datetime.now().isoformat(),
            "source": "Redpanda - client_tickets",
            "total_tickets": int(total_tickets)
        },
        "statistiques_generales": {
            "total": int(total_tickets),
            "par_priorite": pdf_stats_priorite.set_index('priorite')['nombre_tickets'].to_dict(),
            "type_plus_frequent": pdf_stats_type.iloc[0]['type_demande'] if len(pdf_stats_type) > 0 else None,
            "equipe_plus_chargee": pdf_charge_equipes.iloc[0]['equipe_assignee'] if len(pdf_charge_equipes) > 0 else None
        },
        "repartition_types": pdf_stats_type[['type_demande', 'nombre_tickets']].to_dict(orient='records'),
        "repartition_equipes": pdf_charge_equipes[['equipe_assignee', 'total_tickets']].to_dict(orient='records')
    }
    
    with open(f"{output_dir}/rapport_synthese.json", 'w', encoding='utf-8') as f:
        json.dump(rapport, f, indent=2, ensure_ascii=False)
    
    print(f"  ✓ Rapport synthétique: {output_dir}/rapport_synthese.json")


def afficher_resume(output_dir):
    """Affiche un résumé des fichiers exportés"""
    print("\n" + "="*80)
    print(" 📊 RÉSUMÉ DES EXPORTS")
    print("="*80)
    
    output_path = Path(output_dir)
    print(f"\n📁 Dossier d'export: {output_path.absolute()}")
    print("\n📦 Fichiers générés:\n")
    
    fichiers = [
        ("Tickets complets", ["tickets_complets.csv", "tickets_complets.json", "tickets_complets.xlsx"]),
        ("Stats par type", ["stats_par_type.csv", "stats_par_type.json"]),
        ("Stats par priorité", ["stats_par_priorite.csv", "stats_par_priorite.json"]),
        ("Charge équipes", ["charge_equipes.csv", "charge_equipes.json"]),
        ("Top clients", ["top_clients.csv", "top_clients.json"]),
        ("Rapport synthèse", ["rapport_synthese.json"])
    ]
    
    for category, files in fichiers:
        print(f"  {category}:")
        for file in files:
            file_path = output_path / file
            if file_path.exists():
                size_kb = file_path.stat().st_size / 1024
                print(f"    ✓ {file} ({size_kb:.1f} Ko)")
    
    print("\n" + "="*80)
    print("\n💡 Formats disponibles:")
    print("  • CSV   : Ouvrez directement dans Excel, importez dans Power BI/Tableau")
    print("  • JSON  : Utilisez dans des APIs, dashboards web, applications")
    print("  • Excel : Format natif Excel (si openpyxl installé)")
    print("\n✅ Export réussi avec Pandas - Pas de dépendance Hadoop!")
    print("="*80)


def main():
    """Fonction principale"""
    print("="*80)
    print(" Export Simplifié avec Pandas - InduTech POC")
    print("="*80)
    
    # Créer le dossier d'export
    output_dir = Path(OUTPUT_DIR)
    output_dir.mkdir(exist_ok=True)
    
    # Créer la session Spark
    print("\n[Init] Création de la session Spark...")
    spark = creer_spark_session()
    print(f"✓ Spark {spark.version} démarré")
    
    # Lire les données
    print("\n[Init] Lecture des données depuis Redpanda...")
    try:
        df = lire_donnees(spark)
        nb_tickets = df.count()
        print(f"✓ {nb_tickets} tickets chargés")
        
        if nb_tickets == 0:
            print("\n⚠️  Aucun ticket trouvé!")
            print("   Lancez 'ticket_producer.py' pour générer des données")
            spark.stop()
            return
        
    except Exception as e:
        print(f"✗ Erreur: {e}")
        spark.stop()
        return
    
    # Exports avec Pandas
    print("\n" + "="*80)
    print(" DÉBUT DES EXPORTS (via Pandas)")
    print("="*80)
    
    try:
        exporter_avec_pandas(df, OUTPUT_DIR)
        
        print("\n" + "="*80)
        print(" ✅ TOUS LES EXPORTS SONT TERMINÉS!")
        print("="*80)
        
        afficher_resume(OUTPUT_DIR)
        
    except Exception as e:
        print(f"\n✗ Erreur lors de l'export: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        spark.stop()
        print("\n✓ Session Spark arrêtée")


if __name__ == "__main__":
    main()