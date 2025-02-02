# README

---

## Architecture des Services

Ce projet Docker Compose configure plusieurs services intégrés pour le traitement des données, la visualisation et le monitoring. Voici un aperçu des composants et de leurs rôles, ainsi que les adresses IP et ports pour accéder à leurs interfaces respectives.

### 1. Composants Principaux

1. **App (FastAPI)**
   - **Description** : Service principal de l'application. Utilise FastAPI pour lancer une API web qui envoie périodiquement des données dans Kafka.
   - **Accès** : http://localhost:5000 ou http://localhost (port 80 redirigé vers 5000).
   - **IP Interne** : Utilise le réseau `producer-net`.

2. **Kafka**
   - **Description** : Système de gestion de flux de messages, utilisé pour envoyer et consommer des messages en temps réel.
   - **Port** : 9092 (Bootstrap Server pour les producteurs et consommateurs), 7071 (pour le monitoring JMX via Prometheus).
   - **IP Interne** : 172.20.0.2.
   - **Remarque** : Connecté à `zookeeper` pour la gestion de la configuration et des brokers.

3. **Zookeeper**
   - **Description** : Service de coordination pour Kafka, assurant la synchronisation des brokers et la gestion des configurations.
   - **Port** : 2181 (port de communication de Zookeeper).
   - **IP Interne** : 172.20.0.3.

4. **Spark**
   - **Spark-Master** : Processus maître Spark qui distribue les tâches aux `Spark-Worker`.
     - **Ports** : 7077 (RPC pour les workers), 8080 (interface web).
     - **IP Interne** : 172.21.0.4.

   - **Spark-Worker** : Exécute les tâches distribuées par le `Spark-Master`.
     - **Connexion** : Se connecte automatiquement à `Spark-Master` via le port 7077.

5. **InfluxDB**
   - **Description** : Base de données spécialisée pour le stockage des données de séries temporelles, utilisée ici pour le monitoring.
   - **Port** : 8086 (accès à l'API et aux données).
   - **IP Interne** : Connecté aux réseaux `influxdb-net` et `grafana-net`.

6. **Grafana**
   - **Description** : Plateforme de visualisation des données stockées dans InfluxDB.
   - **Port** : 3000.
   - **Accès** : http://localhost:3000.
   - **Identifiants par défaut** : `admin` / `admin_password`.

7. **Prometheus**
   - **Description** : Service de collecte de métriques, utilisé pour surveiller Kafka et Spark.
   - **Port** : 9090.
   - **Accès** : http://localhost:9090.

8. **Telegraf**
   - **Description** : Agent de collecte de métriques, envoie les données d'observation dans InfluxDB.
   - **Configuration** : Personnalisée via les fichiers `telegraf.conf` et `start_telegraf.sh`.

### 2. Résumé des Adresses et Ports des Services

| Service         | Description              | Adresse d’Accès                         |
|-----------------|--------------------------|-----------------------------------------|
| App (FastAPI)   | API de l'application     | http://localhost:5000 (ou 80 et 443)    |
| Kafka           | Broker de messages       | localhost:9092                          |
| Zookeeper       | Gestion Kafka            | localhost:2181                          |
| Spark-Master    | Interface Spark          | localhost:8080                          |
| Spark-Worker    | Exécuteur Spark          | Utilise le Spark-Master                 |
| InfluxDB        | Base de données TSDB     | http://localhost:8086                   |
| Grafana         | Visualisation            | http://localhost:3000                   |
| Prometheus      | Monitoring               | http://localhost:9090                   |
| Telegraf        | Collecte de métriques    | Configuré pour InfluxDB                 |

---

## Fonctionnement du Script `main.py`

### 1. Description de `main.py`

Le fichier `main.py` est le point d'entrée de l'application API FastAPI. Il effectue des requêtes périodiques à l'API OKX pour récupérer des données de marché en crypto et les envoie ensuite à Kafka.

- **Configuration** : Charge les informations d'authentification pour l'API OKX et Kafka depuis le fichier `.env`.
- **Processus Kafka** : Envoie les données obtenues à Kafka dans le `default_topic`.
- **Periodic Fetching** : Utilise un `threading.Thread` pour lancer une tâche en arrière-plan qui récupère les données toutes les `INTERVAL_SECONDS` secondes.

### 2. Exécution et Test de l'Envoi de Données

- **Démarrage de la Récupération Périodique** : La tâche périodique est automatiquement lancée au démarrage de l’application.
- **Route FastAPI** : Vous pouvez également déclencher manuellement la récupération des données en accédant à :
  ```bash
  curl -X POST http://localhost/start_fetch


3. Commandes de Vérification dans Kafka
Pour vérifier que les messages sont envoyés correctement dans Kafka, vous pouvez lancer un consommateur Kafka et observer les messages envoyés dans le default_topic.

Lancer un Consommateur Kafka :

    ```bash
    docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic default_topic --from-beginning

