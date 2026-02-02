"""
Producteur de tickets clients pour Redpanda (Version Docker)
Génère des tickets aléatoires et les envoie au topic client_tickets
"""

import json
import random
import os
from datetime import datetime
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError
import time

# Configuration depuis variables d'environnement
REDPANDA_BROKER = os.getenv('REDPANDA_BROKER', 'localhost:19092')
TOPIC_NAME = os.getenv('TOPIC_NAME', 'client_tickets')

# Données de référence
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


def attendre_redpanda():
    """Attend que Redpanda soit prêt"""
    print(f"⏳ Attente de la disponibilité de Redpanda ({REDPANDA_BROKER})...")
    max_retries = 30
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=REDPANDA_BROKER,
                client_id='ticket_producer_healthcheck',
                request_timeout_ms=5000
            )
            admin_client.close()
            print("✓ Redpanda est prêt!")
            return True
        except Exception as e:
            retry_count += 1
            print(f"  Tentative {retry_count}/{max_retries}... ({e})")
            time.sleep(2)
    
    print("✗ Impossible de se connecter à Redpanda")
    return False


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


def produire_tickets_continu():
    """
    Produit des tickets en continu (mode Docker)
    """
    try:
        producer = KafkaProducer(
            bootstrap_servers=REDPANDA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3
        )
        
        print(f"\n🚀 Production continue de tickets...")
        print(f"📊 Broker: {REDPANDA_BROKER}")
        print(f"📝 Topic: {TOPIC_NAME}")
        print(f"⏱️  Intervalle: 2 secondes entre chaque ticket\n")
        
        ticket_counter = 1
        
        while True:
            ticket = generer_ticket(ticket_counter)
            
            try:
                future = producer.send(
                    TOPIC_NAME,
                    key=ticket['ticket_id'],
                    value=ticket
                )
                future.get(timeout=10)
                
                if ticket_counter % 10 == 0:
                    print(f"✓ {ticket_counter} tickets envoyés...")
                
                ticket_counter += 1
                time.sleep(2)  # Pause entre tickets
                
            except KafkaError as e:
                print(f"✗ Erreur d'envoi: {e}")
                time.sleep(5)
        
    except KeyboardInterrupt:
        print("\n\n⚠️  Arrêt demandé")
    except Exception as e:
        print(f"\n✗ Erreur fatale: {e}")
    finally:
        if 'producer' in locals():
            producer.close()
        print("✓ Producteur arrêté")


def main():
    """Fonction principale"""
    print("="*70)
    print(" Producteur de Tickets Clients - InduTech (Docker)")
    print("="*70)
    
    # Attendre Redpanda
    if not attendre_redpanda():
        return
    
    # Créer le topic
    print("\nCréation du topic...")
    if not creer_topic():
        return
    
    # Afficher un exemple
    print("\n📋 Exemple de ticket:")
    print(json.dumps(generer_ticket(1), indent=2, ensure_ascii=False))
    
    # Production continue
    print("\n" + "="*70)
    produire_tickets_continu()


if __name__ == "__main__":
    main()