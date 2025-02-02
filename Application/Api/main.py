import time
import os
import requests
from fastapi import FastAPI, BackgroundTasks
from kafka import KafkaProducer
from dotenv import load_dotenv
from kafka.errors import NoBrokersAvailable
# Charger les variables d'environnement depuis le fichier .env
load_dotenv()

# Configuration de l'API et de Kafka
API_KEY = os.getenv('API_KEY')
API_SECRET = os.getenv('API_SECRET')
API_PASSPHRASE = os.getenv('API_PASSPHRASE')
ENDPOINT = 'https://www.okx.com/api/v5/market/tickers?instType=SPOT'

# Intervalle en secondes entre chaque récupération (configurable)
INTERVAL_SECONDS = int(os.getenv('INTERVAL_SECONDS', 600))

app = FastAPI()

# Fonction pour créer le producteur Kafka avec des tentatives de reconnexion
def create_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(bootstrap_servers='kafka:9092')
            print("Connexion au broker Kafka réussie.")
            return producer
        except NoBrokersAvailable:
            print("Kafka n'est pas encore disponible, nouvelle tentative dans 5 secondes...")
            time.sleep(5)

# Initialisation du producteur Kafka
producer = create_kafka_producer()

# Fonction pour récupérer les données de l'API OKX et les envoyer dans Kafka
def fetch_and_send_data():
    headers = {
        'OK-ACCESS-KEY': API_KEY,
        'OK-ACCESS-SIGN': API_SECRET,
        'OK-ACCESS-PASSPHRASE': API_PASSPHRASE,
    }

    try:
        response = requests.get(ENDPOINT, headers=headers)
        response.raise_for_status()
        data = response.json()

        # Envoi des données dans Kafka, en tant que message JSON
        for item in data.get('data', []):
            producer.send('default_topic', str(item).encode('utf-8'))
        producer.flush()
        print("Données envoyées dans Kafka avec succès.")

    except requests.exceptions.RequestException as e:
        print(f"Erreur lors de la récupération des données : {e}")

# Route pour déclencher la récupération de données périodiquement
@app.post("/start_fetch")
def start_fetch_data(background_tasks: BackgroundTasks):
    # Lancer la récupération des données en arrière-plan toutes les n secondes
    background_tasks.add_task(schedule_fetch_data)
    return {"status": f"Récupération des données toutes les {INTERVAL_SECONDS} secondes."}

# Planification de la récupération périodique des données
def schedule_fetch_data():
    while True:
        fetch_and_send_data()
        time.sleep(INTERVAL_SECONDS)

@app.get("/")
def read_root():
    return {"Hello": "World"}
