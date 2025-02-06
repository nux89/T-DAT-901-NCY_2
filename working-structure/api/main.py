import time
import os
import requests
import logging
from fastapi import FastAPI
from kafka import KafkaProducer
from dotenv import load_dotenv
from kafka.errors import NoBrokersAvailable, KafkaError
import threading
import json

# Initialisation du logger
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Charger les variables d'environnement depuis le fichier .env
load_dotenv()

# Configuration de l'API et de Kafka
API_KEY = os.getenv('API_KEY', 'default_key')
API_SECRET = os.getenv('API_SECRET', 'default_secret')
API_PASSPHRASE = os.getenv('API_PASSPHRASE', 'default_passphrase')
ENDPOINT = 'https://www.okx.com/api/v5/market/tickers?instType=SPOT'
INTERVAL_SECONDS = int(os.getenv('INTERVAL_SECONDS', 600))
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TOPIC = "crypto_prices"

app = FastAPI()

def create_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=5,
                request_timeout_ms=60000,  # Augmenter le timeout à 60 secondes
                linger_ms=500  # Laisser un petit délai avant d'envoyer les batches
            )
            logger.info("✅ Connexion au broker Kafka réussie.")
            return producer
        except NoBrokersAvailable:
            logger.warning("⚠️ Kafka n'est pas encore disponible, nouvelle tentative dans 5 secondes...")
            time.sleep(5)


producer = create_kafka_producer()

def format_currency_data(item):
    """ Formater les données pour le topic `default_topic` """
    return {
        "CurrencyName": item.get('instId', '').split('-')[0],
        "ExchangeName": "OKX",
        "Volume24H": item.get('vol24h', '0'),
        "Price": item.get('last', '0'),
        "TimeStamp": str(int(time.time()))
    }

def format_exchange_data(item):
    """ Formater les données pour le topic `transaction_topic` """
    return {
        "TradeId": item.get('ts', str(int(time.time()))),
        "Price": item.get('last', '0'),
        "Quantity": item.get('vol24h', '0'),
        "CurrencySymbol": item.get('instId', ''),
        "TimeStamp": str(int(time.time()))
    }

def fetch_and_send_data():
    """ Récupérer les données depuis l'API OKX et les envoyer à Kafka """
    logger.info("📡 Récupération des données depuis l'API OKX...")

    try:
        response = requests.get(ENDPOINT, timeout=10)  # Timeout pour éviter les blocages
        response.raise_for_status()
        data = response.json()

        if 'data' not in data:
            logger.error("❌ Erreur : La réponse de l'API ne contient pas de champ `data`.")
            return

        logger.info(f"✅ {len(data.get('data', []))} entrées récupérées depuis OKX.")

        for item in data.get('data', []):
            try:
                # Formater les données
                currency_data = format_currency_data(item)
                exchange_data = format_exchange_data(item)

                logger.info(f"📤 Envoi de {currency_data} vers `currencies_topic`")
                producer.send(TOPIC, currency_data)

                logger.info(f"📤 Envoi de {exchange_data} vers `transaction_topic`")
                # producer.send('', exchange_data)

            except KafkaError as e:
                logger.error(f"❌ Erreur d'envoi vers Kafka : {e}")

        producer.flush()
        logger.info("✅ Tous les messages ont été envoyés à Kafka avec succès.")

    except requests.exceptions.RequestException as e:
        logger.error(f"❌ Erreur lors de la récupération des données : {e}")
    except json.JSONDecodeError:
        logger.error("❌ Erreur : La réponse de l'API n'est pas un JSON valide.")

def schedule_fetch_data():
    """ Lancer une tâche périodique pour récupérer les données """
    logger.info("Démarrage de la récupération périodique des données.")
    while True:
        fetch_and_send_data()
        logger.info(f"⏳ Attente de {INTERVAL_SECONDS} secondes avant la prochaine récupération.")
        time.sleep(INTERVAL_SECONDS)

@app.on_event("startup")
def start_periodic_fetch():
    """ Lancer le thread de récupération des données au démarrage """
    logger.info("🚀 Lancement de la tâche périodique au démarrage de l'application.")
    threading.Thread(target=schedule_fetch_data, daemon=True).start()

@app.get("/")
def read_root():
    return {"message": "L'API fonctionne !"}

if __name__ == "__main__":
    logger.info("📌 Démarrage de l'application et lancement de la tâche périodique.")
    threading.Thread(target=schedule_fetch_data, daemon=True).start()
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
