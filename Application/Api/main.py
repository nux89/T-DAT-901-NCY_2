import time
import os
import requests
import logging
from fastapi import FastAPI
from kafka import KafkaProducer
from dotenv import load_dotenv
from kafka.errors import NoBrokersAvailable
import threading
import json
from datetime import datetime

# Initialisation du logger
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Charger les variables d'environnement depuis le fichier .env
load_dotenv()

# Configuration de l'API et de Kafka
API_KEY = os.getenv('API_KEY')
API_SECRET = os.getenv('API_SECRET')
API_PASSPHRASE = os.getenv('API_PASSPHRASE')
ENDPOINT = 'https://www.okx.com/api/v5/market/tickers?instType=SPOT'
INTERVAL_SECONDS = int(os.getenv('INTERVAL_SECONDS', 600))

app = FastAPI()

def create_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(bootstrap_servers='kafka:9092')
            logger.info("Connexion au broker Kafka réussie.")
            return producer
        except NoBrokersAvailable:
            logger.warning("Kafka n'est pas encore disponible, nouvelle tentative dans 5 secondes...")
            time.sleep(5)

producer = create_kafka_producer()

def format_currency_data(item):
    return {
        "CurrencyName": item.get('instId', '').split('-')[0],  # Premier élément de BTC-USDT
        "ExchangeName": "OKX",
        "Volume24H": item.get('vol24h', '0'),
        "Price": item.get('last', '0'),
        "TimeStamp": str(int(time.time()))
    }

def format_exchange_data(item):
    return {
        "TradeId": item.get('ts', str(int(time.time()))),
        "Price": item.get('last', '0'),
        "Quantity": item.get('vol24h', '0'),
        "CurrencySymbol": item.get('instId', ''),
        "TimeStamp": str(int(time.time()))
    }

def fetch_and_send_data():
    logger.info("Appel de `fetch_and_send_data` pour récupérer les données.")
    headers = {
        'OK-ACCESS-KEY': API_KEY,
        'OK-ACCESS-SIGN': API_SECRET,
        'OK-ACCESS-PASSPHRASE': API_PASSPHRASE,
    }
    try:
        response = requests.get(ENDPOINT, headers=headers)
        response.raise_for_status()
        data = response.json()
        logger.info("Données récupérées depuis l'API OKX.")

        for item in data.get('data', []):
            try:
                # Formater les données pour les deux topics
                currency_data = format_currency_data(item)
                exchange_data = format_exchange_data(item)

                # Envoyer aux topics respectifs
                producer.send('default_topic', json.dumps(currency_data).encode('utf-8'))
                producer.send('transaction_topic', json.dumps(exchange_data).encode('utf-8'))
                
                logger.info(f"Messages envoyés pour {currency_data['CurrencyName']}")
            except Exception as e:
                logger.error(f"Erreur d'envoi vers Kafka: {e}")
        
        producer.flush()
        logger.info("Tous les messages ont été envoyés dans Kafka avec succès.")

    except requests.exceptions.RequestException as e:
        logger.error(f"Erreur lors de la récupération des données : {e}")

def schedule_fetch_data():
    logger.info("Démarrage de la récupération périodique des données dans `schedule_fetch_data`.")
    while True:
        fetch_and_send_data()
        logger.info(f"Attente de {INTERVAL_SECONDS} secondes avant la prochaine récupération.")
        time.sleep(INTERVAL_SECONDS)

@app.on_event("startup")
def start_periodic_fetch():
    logger.info("Lancement de la tâche périodique au démarrage de l'application.")
    threading.Thread(target=schedule_fetch_data, daemon=True).start()

@app.get("/")
def read_root():
    return {"Hello": "World"}

if __name__ == "__main__":
    logger.info("Démarrage de l'application et lancement de la tâche périodique.")
    threading.Thread(target=schedule_fetch_data, daemon=True).start()
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=5000)
