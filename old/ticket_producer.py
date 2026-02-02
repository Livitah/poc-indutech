"""
Producteur de tickets clients pour Redpanda
Génère des tickets aléatoires et les envoie au topic client_tickets
"""

import json
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
import time

# Configuration
REDPANDA_BROKER = 'localhost:19092'
TOPIC_NAME = 'client_tickets'

# Données de référence pour la génération aléatoire
TYPES_DEMANDE = [
    'Question technique',
    'Réclamation',
    'Demande d\'information',
    'Support produit',
    'Facturation',
    'Retour produit',
    'Modification commande'
]

PRIORITES = ['Basse', 'Moyenne', 'Haute', 'Critique']

DEMANDES_EXEMPLES = [
    'Mon produit ne fonctionne pas correctement',
    'Je souhaite connaître le statut de ma commande',
    'Comment utiliser la fonctionnalité X ?',
    'Je n\'ai pas reçu ma facture',
    'Je voudrais modifier mon abonnement',
    'Le produit est défectueux, je souhaite un remboursement',
    'Problème de connexion à mon compte',
    'Demande de documentation technique',
    'Question sur les délais de livraison',
    'Besoin d\'assistance pour l\'installation'
]


def creer_topic():
    """Crée le topic client_tickets dans Redpanda"""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=REDPANDA_BROKER,
            client_id='ticket_producer_admin'
        )
        
        topic = NewTopic(
            name=TOPIC_NAME,
            num_partitions=3,
            replication_factor=1
        )
        
        # Vérifier si le topic existe déjà
        existing_topics = admin_client.list_topics()
        if TOPIC_NAME not in existing_topics:
            admin_client.create_topics(new_topics=[topic], validate_only=False)
            print(f"✓ Topic '{TOPIC_NAME}' créé avec succès")
        else:
            print(f"✓ Topic '{TOPIC_NAME}' existe déjà")
        
        admin_client.close()
        return True
        
    except Exception as e:
        print(f"✗ Erreur lors de la création du topic: {e}")
        return False


def generer_ticket(ticket_id):
    """Génère un ticket client aléatoire"""
    ticket = {
        'ticket_id': f'TKT-{ticket_id:06d}',
        'client_id': f'CLI-{random.randint(1000, 9999)}',
        'date_creation': datetime.now().isoformat(),
        'demande': random.choice(DEMANDES_EXEMPLES),
        'type_demande': random.choice(TYPES_DEMANDE),
        'priorite': random.choice(PRIORITES)
    }
    return ticket


def produire_tickets(nombre_tickets=100, intervalle=1):
    """
    Produit des tickets dans Redpanda
    
    Args:
        nombre_tickets: Nombre total de tickets à générer
        intervalle: Temps d'attente entre chaque ticket (en secondes)
    """
    try:
        # Configuration du producteur Kafka
        producer = KafkaProducer(
            bootstrap_servers=REDPANDA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',  # Attendre la confirmation de tous les réplicas
            retries=3
        )
        
        print(f"\n🚀 Début de la production de {nombre_tickets} tickets...")
        print(f"📊 Broker: {REDPANDA_BROKER}")
        print(f"📝 Topic: {TOPIC_NAME}")
        print(f"⏱️  Intervalle: {intervalle}s\n")
        
        tickets_envoyes = 0
        
        for i in range(1, nombre_tickets + 1):
            ticket = generer_ticket(i)
            
            # Envoi du ticket au topic
            future = producer.send(
                TOPIC_NAME,
                key=ticket['ticket_id'],
                value=ticket
            )
            
            # Attendre la confirmation
            result = future.get(timeout=10)
            
            tickets_envoyes += 1
            
            # Affichage périodique
            if tickets_envoyes % 10 == 0:
                print(f"✓ {tickets_envoyes} tickets envoyés...")
            
            # Pause entre les envois
            time.sleep(intervalle)
        
        # Flush pour s'assurer que tous les messages sont envoyés
        producer.flush()
        producer.close()
        
        print(f"\n✅ Production terminée: {tickets_envoyes} tickets envoyés avec succès!")
        
    except Exception as e:
        print(f"\n✗ Erreur lors de la production: {e}")
        raise


def afficher_exemple_ticket():
    """Affiche un exemple de ticket généré"""
    print("\n📋 Exemple de ticket généré:")
    print("=" * 60)
    exemple = generer_ticket(1)
    print(json.dumps(exemple, indent=2, ensure_ascii=False))
    print("=" * 60)


def main():
    """Fonction principale"""
    print("="*60)
    print(" Système de Production de Tickets Clients - InduTech")
    print("="*60)
    
    # Étape 1: Créer le topic
    print("\n[1/3] Création du topic Redpanda...")
    if not creer_topic():
        print("Impossible de continuer sans le topic. Vérifiez que Redpanda est démarré.")
        return
    
    # Étape 2: Afficher un exemple
    print("\n[2/3] Génération d'un exemple de ticket...")
    afficher_exemple_ticket()
    
    # Étape 3: Produire les tickets
    print("\n[3/3] Production des tickets...")
    try:
        # Configuration par défaut: 50 tickets avec 0.5s d'intervalle
        produire_tickets(nombre_tickets=50, intervalle=0.5)
    except KeyboardInterrupt:
        print("\n\n⚠️  Production interrompue par l'utilisateur")
    except Exception as e:
        print(f"\n✗ Erreur fatale: {e}")


if __name__ == "__main__":
    main()