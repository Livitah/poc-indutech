# 🎯 POC Système de Gestion de Tickets Clients - InduTech

[![Docker](https://img.shields.io/badge/Docker-Ready-2496ED?logo=docker)](https://www.docker.com/)
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-E25A1C?logo=apachespark)](https://spark.apache.org/)
[![Redpanda](https://img.shields.io/badge/Redpanda-Latest-FF6154)](https://redpanda.com/)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python)](https://www.python.org/)

> **Pipeline de données en temps réel pour l'analyse et le traitement de tickets clients**  
> Projet réalisé dans le cadre d'un POC (Proof of Concept) pour InduTech

---

## 📹 Vidéo de Démonstration

> 🎥 **Lien vidéo** : [https://www.loom.com/share/78e3e8bee9974d88a9e76f7e541cda42]

**Contenu de la vidéo :**
- Architecture du système
- Démarrage avec Docker Compose
- Production de tickets en temps réel
- Traitement streaming avec PySpark
- Visualisation dans Redpanda Console
- Consultation des résultats exportés

---

## 📋 Table des Matières

- [Vue d'ensemble](#-vue-densemble)
- [Architecture](#-architecture)
- [Fonctionnalités](#-fonctionnalités)
- [Prérequis](#-prérequis)
- [Installation](#-installation)
- [Utilisation](#-utilisation)
- [Diagrammes](#-diagrammes)
- [Technologies](#-technologies)
- [Structure du Projet](#-structure-du-projet)
- [Monitoring](#-monitoring)
- [Troubleshooting](#-troubleshooting)

---

## 🎯 Vue d'ensemble

Ce POC démontre la mise en place d'un **pipeline de données en temps réel** pour le traitement et l'analyse de tickets clients. Le système ingère des tickets générés en continu, les traite avec Apache Spark, et produit des analyses exploitables.

### Objectifs du POC

✅ **Ingestion temps réel** : Réception continue de tickets via Redpanda (Kafka)  
✅ **Traitement distribué** : Analyse avec PySpark en streaming  
✅ **Enrichissement** : Attribution automatique d'équipes de support  
✅ **Agrégations** : Statistiques par type, priorité, équipe, fenêtre temporelle  
✅ **Exports** : Données disponibles en CSV, JSON, Excel  
✅ **Conteneurisation** : Déploiement simplifié avec Docker  
✅ **Scalabilité** : Architecture prête pour la production  

### Cas d'usage

- **Centre de support** : Analyse en temps réel du flux de tickets
- **Dashboard managérial** : Statistiques actualisées toutes les 10 secondes
- **Alerting** : Détection de pics de tickets critiques
- **Reporting** : Exports automatisés pour rapports quotidiens

---

## 🏗️ Architecture

### Architecture Globale

```mermaid
graph TB
    subgraph "Génération de Données"
        A[🎲 Générateur de Tickets<br/>Python Producer]
    end
    
    subgraph "Message Broker"
        B[📨 Redpanda<br/>Topic: client_tickets]
        C[🖥️ Redpanda Console<br/>Interface Web]
    end
    
    subgraph "Traitement"
        D[⚡ PySpark Streaming<br/>Transformations + Analyses]
    end
    
    subgraph "Sorties"
        E[💾 Exports<br/>CSV / JSON / Excel]
        F[📊 Statistiques Temps Réel<br/>Console Output]
    end
    
    A -->|Tickets JSON| B
    B -.->|Monitoring| C
    B -->|Stream| D
    D -->|Toutes les 10s| F
    D -->|Batch final| E
    
    style A fill:#e1f5ff
    style B fill:#fff3e0
    style D fill:#f3e5f5
    style E fill:#e8f5e9
    style F fill:#e8f5e9
```

### Flux de Données Détaillé

```mermaid
sequenceDiagram
    participant P as 🎲 Producer
    participant R as 📨 Redpanda
    participant S as ⚡ Spark Streaming
    participant O as 💾 Output
    
    Note over P: Génération continue<br/>1 ticket / 2s
    
    loop Toutes les 2 secondes
        P->>R: Envoi ticket JSON
        Note over R: Topic: client_tickets<br/>3 partitions
    end
    
    rect rgb(240, 248, 255)
        Note over S: Traitement Streaming<br/>Batch: 10 secondes
        R->>S: Lecture stream
        S->>S: Parse JSON
        S->>S: Enrichissement<br/>(équipe assignée)
        S->>S: Agrégations<br/>(type, priorité, équipe)
    end
    
    S->>O: Affichage console
    S->>O: Export fichiers
    
    Note over O: CSV, JSON, Excel<br/>Statistiques complètes
```

### Architecture Technique Docker

```mermaid
graph LR
    subgraph "Docker Network: indutech-network"
        subgraph "Container: redpanda"
            R[Redpanda Broker<br/>Port: 19092]
        end
        
        subgraph "Container: console"
            C[Redpanda Console<br/>Port: 8080]
        end
        
        subgraph "Container: producer"
            P[Python Producer<br/>Génération continue]
        end
        
        subgraph "Container: spark"
            S[PySpark Streaming<br/>Analyse temps réel]
        end
    end
    
    subgraph "Volumes"
        V1[(redpanda-data)]
        V2[exports_resultats/]
    end
    
    P -->|Kafka Protocol| R
    R --> V1
    R -.->|Monitoring| C
    R -->|Stream| S
    S --> V2
    
    style R fill:#fff3e0
    style C fill:#e3f2fd
    style P fill:#e1f5ff
    style S fill:#f3e5f5
    style V1 fill:#fff9c4
    style V2 fill:#fff9c4
```

---

## ✨ Fonctionnalités

### 1. Génération de Tickets

- **Génération automatique** de tickets aléatoires
- **Attributs** : ID, client, date, demande, type, priorité
- **Fréquence** : 1 ticket toutes les 2 secondes
- **Types de demandes** : 7 catégories (technique, facturation, support...)
- **Priorités** : Basse, Moyenne, Haute, Critique

### 2. Traitement Streaming

- **Lecture temps réel** depuis Redpanda
- **Enrichissement automatique** : attribution d'équipe selon le type
- **Score de priorité** : conversion en valeur numérique (1-4)
- **Mise à jour** : toutes les 10 secondes

### 3. Analyses en Temps Réel

#### 📊 Par Type de Demande
- Nombre de tickets par catégorie
- Équipe assignée
- Priorité moyenne

#### 🎯 Par Priorité
- Distribution Critique / Haute / Moyenne / Basse
- Pourcentages

#### 👥 Par Équipe
- Charge de travail totale
- Nombre de tickets critiques et haute priorité
- Score moyen

#### ⏰ Par Fenêtre Temporelle
- Agrégations par minute
- Évolution du volume
- Détection de pics

### 4. Exports

- **Format CSV** : Compatible Excel, Power BI, Tableau
- **Format JSON** : Pour APIs et applications web
- **Format Excel** : Avec openpyxl (optionnel)
- **Rapport synthétique** : JSON avec métadonnées et KPIs

---

## 🔧 Prérequis

### Logiciels Requis

- **Docker Desktop** 20.10+
- **Docker Compose** 2.0+
- **4 Go RAM** minimum disponible
- **10 Go** espace disque

### Ports Utilisés

| Service | Port | Usage |
|---------|------|-------|
| Redpanda Kafka | 19092 | API Kafka externe |
| Redpanda Schema Registry | 18081 | Schémas Avro/JSON |
| Redpanda Admin API | 19644 | Administration |
| Redpanda Console | 8080 | Interface Web |

---

## 🚀 Installation

### 1. Cloner le Projet

```bash
git clone https://github.com/votre-repo/indutech-poc.git
cd indutech-poc
```

### 2. Vérifier les Fichiers

```bash
ls -la
# Vous devriez voir :
# - docker-compose.yml
# - Dockerfile.producer
# - Dockerfile.spark
# - ticket_producer.py
# - spark_ticket_processor.py
# - export_pandas.py
# - requirements.txt
# - requirements_spark.txt
```

### 3. Démarrer le Système

```bash
# Construction et démarrage
docker-compose up --build -d

# Vérification
docker-compose ps
```

**Résultat attendu :**
```
NAME                  STATUS
indutech-redpanda     Up (healthy)
indutech-console      Up
indutech-producer     Up
indutech-spark        Up
```

---

## 💻 Utilisation

### Démarrage Complet

```bash
# Démarrer tous les services
docker-compose up -d

# Suivre les logs en temps réel
docker-compose logs -f

# Logs d'un service spécifique
docker-compose logs -f spark-processor
```

### Accès à l'Interface Web

Ouvrez votre navigateur : **http://localhost:8080**

Vous pourrez :
- ✅ Voir le topic `client_tickets`
- ✅ Consulter les messages en temps réel
- ✅ Vérifier les métriques de production/consommation

### Consultation des Statistiques

Les statistiques s'affichent dans les logs Spark toutes les **10 secondes** :

```bash
docker-compose logs -f spark-processor
```

Vous verrez :

```
-------------------------------------------
Batch: 5
-------------------------------------------
tickets_par_type:
+---------------------+---------------------+---------------+
|type_demande         |equipe_assignee      |nombre_tickets |
+---------------------+---------------------+---------------+
|Support produit      |Équipe Technique     |45             |
|Question technique   |Équipe Technique     |38             |
|Réclamation          |Équipe Service Client|32             |
...

tickets_par_priorite:
+--------+---------------+
|priorite|nombre_tickets |
+--------+---------------+
|Critique|23             |
|Haute   |56             |
|Moyenne |48             |
|Basse   |35             |
+--------+---------------+
```

### Accès aux Exports

Les fichiers exportés sont dans `./exports_resultats/` :

```bash
# Lister les exports
ls -la exports_resultats/

# Ouvrir avec Excel
open exports_resultats/tickets_complets.csv

# Voir le rapport JSON
cat exports_resultats/rapport_synthese.json
```

### Arrêt du Système

```bash
# Arrêter tous les services
docker-compose down

# Arrêter et supprimer les données
docker-compose down -v
```

---

## 📊 Diagrammes

### Pipeline ETL Complet

```mermaid
flowchart TD
    Start([🚀 Démarrage Docker Compose]) --> Init[Initialisation des Services]
    
    Init --> R[📨 Redpanda Démarré<br/>Healthcheck OK]
    Init --> C[🖥️ Console Web Démarrée<br/>Port 8080]
    
    R --> P[🎲 Producer Démarré<br/>Attente 15s]
    
    P --> Gen{Génération<br/>Continue}
    Gen -->|Toutes les 2s| Create[Créer Ticket]
    Create --> Send[Envoyer à Redpanda<br/>Topic: client_tickets]
    Send --> Gen
    
    R --> Stream[⚡ Spark Streaming<br/>Démarré]
    
    Stream --> Read[Lire Stream Kafka]
    Read --> Parse[Parser JSON]
    Parse --> Transform[Transformations:<br/>- Équipe assignée<br/>- Score priorité<br/>- Timestamp]
    Transform --> Agg[Agrégations:<br/>- Par type<br/>- Par priorité<br/>- Par équipe<br/>- Par fenêtre temps]
    
    Agg --> Output1[📊 Affichage Console<br/>Toutes les 10s]
    Agg --> Output2[💾 Exports Fichiers<br/>CSV, JSON, Excel]
    
    Output1 --> Loop{Continuer?}
    Loop -->|Oui| Read
    Loop -->|Non| End([🛑 Arrêt])
    
    style Start fill:#c8e6c9
    style R fill:#fff3e0
    style P fill:#e1f5ff
    style Stream fill:#f3e5f5
    style Output1 fill:#e8f5e9
    style Output2 fill:#e8f5e9
    style End fill:#ffcdd2
```

### Modèle de Données

```mermaid
erDiagram
    TICKET {
        string ticket_id PK "TKT-XXXXXX"
        string client_id FK "CLI-XXXX"
        datetime date_creation
        string demande
        string type_demande
        string priorite
    }
    
    TICKET_ENRICHI {
        string ticket_id PK
        string client_id FK
        datetime date_creation_ts
        string demande
        string type_demande
        string priorite
        string equipe_assignee "Calculé"
        int score_priorite "1-4"
        datetime traitement_timestamp
    }
    
    STATS_TYPE {
        string type_demande
        string equipe_assignee
        int nombre_tickets
        float priorite_moyenne
    }
    
    STATS_PRIORITE {
        string priorite
        int nombre_tickets
        float pourcentage
    }
    
    STATS_EQUIPE {
        string equipe_assignee
        int total_tickets
        int tickets_critiques
        int tickets_haute
        float score_moyen
    }
    
    TICKET ||--|| TICKET_ENRICHI : "Enrichissement"
    TICKET_ENRICHI ||--o{ STATS_TYPE : "Agrégation"
    TICKET_ENRICHI ||--o{ STATS_PRIORITE : "Agrégation"
    TICKET_ENRICHI ||--o{ STATS_EQUIPE : "Agrégation"
```

### Règles d'Attribution d'Équipe

```mermaid
flowchart LR
    Ticket[📋 Nouveau Ticket] --> Type{Type de<br/>Demande?}
    
    Type -->|Question technique| Tech[👨‍💻 Équipe Technique]
    Type -->|Support produit| Tech
    Type -->|Réclamation| SC[📞 Équipe Service Client]
    Type -->|Demande d'information| SC
    Type -->|Retour produit| Log[📦 Équipe Logistique]
    Type -->|Facturation| Compta[💰 Équipe Comptabilité]
    Type -->|Modification commande| Ventes[🛒 Équipe Ventes]
    Type -->|Autre| General[🔧 Équipe Générale]
    
    style Ticket fill:#e1f5ff
    style Tech fill:#c8e6c9
    style SC fill:#fff9c4
    style Log fill:#f8bbd0
    style Compta fill:#b3e5fc
    style Ventes fill:#d1c4e9
    style General fill:#e0e0e0
```

---

## 🛠️ Technologies

| Catégorie | Technologie | Version | Usage |
|-----------|-------------|---------|-------|
| **Message Broker** | Redpanda | Latest | Streaming de données |
| **Traitement** | Apache Spark | 3.5.0 | Analyse distribuée |
| | PySpark | 3.5.0 | API Python Spark |
| **Langage** | Python | 3.11 | Producteur |
| | Python | 3.8 | Spark (container) |
| **Bibliothèques** | kafka-python | 2.0.2 | Client Kafka |
| | pandas | 2.0+ | Export données |
| **Conteneurisation** | Docker | 20.10+ | Isolation services |
| | Docker Compose | 2.0+ | Orchestration |
| **Runtime Java** | Eclipse Temurin | 11 | JVM pour Spark |

---

## 📁 Structure du Projet

```
indutech-poc/
├── 📄 docker-compose.yml          # Orchestration des services
├── 📄 Dockerfile.producer         # Image du générateur
├── 📄 Dockerfile.spark            # Image Spark
├── 📄 .dockerignore               # Exclusions Docker
│
├── 🐍 ticket_producer.py          # Générateur de tickets
├── 🐍 spark_ticket_processor.py   # Streaming PySpark
├── 🐍 spark_batch_analysis.py     # Analyse batch
├── 🐍 export_pandas.py            # Export avec Pandas
│
├── 📋 requirements.txt            # Dépendances Producer
├── 📋 requirements_spark.txt      # Dépendances Spark
│
├── 📁 exports_resultats/          # Exports générés
│   ├── tickets_complets.csv
│   ├── tickets_complets.json
│   ├── stats_par_type.csv
│   ├── stats_par_priorite.csv
│   ├── charge_equipes.csv
│   └── rapport_synthese.json
│
├── 📁 checkpoints/                # Checkpoints Spark
│
└── 📖 README.md                   # Cette documentation
```

---

## 📈 Monitoring

### Métriques Clés

**Via Redpanda Console** (http://localhost:8080):
- Nombre de messages produits
- Lag des consommateurs
- Taille du topic
- Throughput

**Via Logs Spark**:
- Nombre de tickets traités
- Distribution par type/priorité
- Charge par équipe
- Latence de traitement

### Commandes Docker

```bash
# État des conteneurs
docker-compose ps

# Ressources utilisées
docker stats

# Logs en temps réel
docker-compose logs -f

# Logs d'un service
docker-compose logs -f producer

# Entrer dans un conteneur
docker exec -it indutech-redpanda /bin/bash

# Lister les topics
docker exec indutech-redpanda rpk topic list

# Consommer des messages
docker exec indutech-redpanda rpk topic consume client_tickets --num 10
```

---

## 🐛 Troubleshooting

### Le producteur ne démarre pas

```bash
# Vérifier les logs
docker-compose logs producer

# Vérifier que Redpanda est healthy
docker-compose ps

# Redémarrer Redpanda
docker-compose restart redpanda
```

### Spark ne traite pas les données

```bash
# Vérifier la connexion Kafka
docker exec indutech-redpanda rpk topic describe client_tickets

# Vérifier les logs Spark
docker-compose logs spark-processor

# Redémarrer Spark
docker-compose restart spark-processor
```

### Ports déjà utilisés

```bash
# Windows
netstat -ano | findstr :19092

# Linux/Mac
lsof -i :19092

# Modifier les ports dans docker-compose.yml
ports:
  - "29092:19092"  # Utiliser un autre port
```

### Pas d'exports générés

```bash
# Vérifier le volume
ls -la exports_resultats/

# Vérifier les permissions
docker exec -it indutech-spark ls -la /app/exports_resultats

# Relancer l'export
docker-compose restart spark-processor
```

---

## 📝 Scénarios d'Utilisation

### Démonstration Rapide (5 minutes)

```bash
# 1. Démarrer
docker-compose up -d

# 2. Attendre 30 secondes
sleep 30

# 3. Voir l'interface
open http://localhost:8080

# 4. Voir les statistiques
docker-compose logs -f spark-processor

# 5. Consulter les exports
ls -la exports_resultats/
```

### Production Continue + Analyses Périodiques

```bash
# Démarrer seulement Redpanda et le producteur
docker-compose up -d redpanda console producer

# Lancer une analyse quand souhaité
docker-compose run --rm spark-processor
```

### Test avec Volume Limité

```bash
# Modifier ticket_producer.py pour limiter à 100 tickets
# Puis démarrer
docker-compose up
```

---

## 🎓 Points Clés Techniques

### Résilience

- ✅ **Healthchecks** sur Redpanda
- ✅ **Restart automatique** du producteur
- ✅ **Checkpoints Spark** pour reprise après crash
- ✅ **Watermarking** pour gérer les données en retard

### Performance

- ✅ **3 partitions** Kafka pour parallélisme
- ✅ **Shuffle optimisé** (4 partitions)
- ✅ **Adaptive Query Execution** activée
- ✅ **Batch toutes les 10s** pour équilibrer latence/débit

### Scalabilité

- ✅ **Producteur réplicable** (docker-compose scale)
- ✅ **Redpanda multi-nœuds** ready
- ✅ **Spark cluster** ready (changer master)

---


## 📄 Licence

Ce projet est un POC réalisé dans un cadre pédagogique.

---

## 🙏 Remerciements

- **Apache Spark** pour le moteur de traitement distribué
- **Redpanda** pour le message broker haute performance
- **Docker** pour la conteneurisation
- **InduTech** pour l'opportunité de réaliser ce POC

---

## 📚 Ressources

- [Documentation Spark Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Documentation Redpanda](https://docs.redpanda.com/)
- [Docker Compose Reference](https://docs.docker.com/compose/)
- [PySpark API](https://spark.apache.org/docs/latest/api/python/)

---

<div align="center">
  <strong>🚀 Merci d'avoir consulté ce POC ! 🚀</strong>
  
  Si vous avez des questions, n'hésitez pas à me contacter.
</div>