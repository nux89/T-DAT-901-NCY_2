import time
import os
import requests
import logging
from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer
from dotenv import load_dotenv
from kafka.errors import NoBrokersAvailable, KafkaError
import threading
import json
from motor.motor_asyncio import AsyncIOMotorClient
import asyncio
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from datetime import datetime, timedelta
from typing import List, Dict, Any
import traceback

# Configuration du logging détaillé
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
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

# Configuration MongoDB avec plus de logs
try:
    MONGODB_URL = os.getenv('MONGODB_URL', 'mongodb://root:example@mongodb:27017')
    logger.info(f"Tentative de connexion à MongoDB avec l'URL: {MONGODB_URL}")
    client = AsyncIOMotorClient(MONGODB_URL)
    db = client.crypto_db
    collection = db.crypto_prices
    # Test de la connexion
    client.admin.command('ping')
    logger.info("✅ Connexion MongoDB établie avec succès")
except Exception as e:
    logger.error(f"❌ Erreur de connexion MongoDB: {str(e)}")
    logger.error(traceback.format_exc())
    raise

app = FastAPI()

# Configuration CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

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

async def save_to_mongodb(data):
    """Sauvegarder les données dans MongoDB"""
    try:
        await collection.insert_one(data)
        logger.info(f"✅ Données sauvegardées dans MongoDB: {data}")
    except Exception as e:
        logger.error(f"❌ Erreur lors de la sauvegarde dans MongoDB: {e}")

async def fetch_and_send_data():
    """ Récupérer les données depuis l'API OKX et les envoyer à Kafka et MongoDB """
    logger.info("📡 Récupération des données depuis l'API OKX...")

    try:
        response = requests.get(ENDPOINT, timeout=10)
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

                # Envoi à Kafka
                logger.info(f"📤 Envoi de {currency_data} vers `default_topic`")
                producer.send('default_topic', currency_data)

                logger.info(f"📤 Envoi de {exchange_data} vers `transaction_topic`")
                producer.send('transaction_topic', exchange_data)

                # Sauvegarde dans MongoDB
                await save_to_mongodb(currency_data)

            except KafkaError as e:
                logger.error(f"❌ Erreur d'envoi vers Kafka : {e}")

        producer.flush()
        logger.info("✅ Tous les messages ont été envoyés à Kafka avec succès.")

    except requests.exceptions.RequestException as e:
        logger.error(f"❌ Erreur lors de la récupération des données : {e}")
    except json.JSONDecodeError:
        logger.error("❌ Erreur : La réponse de l'API n'est pas un JSON valide.")

async def schedule_fetch_data():
    """ Lancer une tâche périodique pour récupérer les données """
    logger.info("Démarrage de la récupération périodique des données.")
    while True:
        await fetch_and_send_data()
        logger.info(f"⏳ Attente de {INTERVAL_SECONDS} secondes avant la prochaine récupération.")
        await asyncio.sleep(INTERVAL_SECONDS)

@app.on_event("startup")
async def start_periodic_fetch():
    """ Lancer la tâche périodique au démarrage """
    logger.info("🚀 Lancement de la tâche périodique au démarrage de l'application.")
    asyncio.create_task(schedule_fetch_data())

@app.get("/")
async def root():
    return {"message": "API is running"}

@app.get("/crypto/{symbol}")
async def get_crypto_data(symbol: str):
    try:
        logger.info(f"Getting data for symbol: {symbol}")
        
        # Requête MongoDB
        query = {
            "CurrencyName": symbol.upper()
        }
        
        # Tri par timestamp
        cursor = collection.find(query).sort("TimeStamp", 1)
        raw_data = await cursor.to_list(length=None)
        
        # Log un exemple de document pour voir sa structure
        if raw_data:
            logger.info(f"Sample document structure: {raw_data[0]}")
        
        logger.info(f"Found {len(raw_data)} raw price points for {symbol}")
        
        # Grouper les données par intervalles de 5 minutes
        candles = {}
        INTERVAL = 300  # 5 minutes en secondes
        
        for item in raw_data:
            try:
                timestamp = int(float(item["TimeStamp"]))
                # Utiliser uniquement le prix principal (à ajuster selon votre structure de données)
                price = float(item.get("Price", 0))  # ou le champ approprié
                
                # Ignorer les prix invalides
                if price <= 0:
                    continue
                
                # Arrondir au plus proche intervalle de 5 minutes
                interval_timestamp = timestamp - (timestamp % INTERVAL)
                
                if interval_timestamp not in candles:
                    candles[interval_timestamp] = {
                        "time": interval_timestamp,
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "prices": [price]
                    }
                else:
                    candle = candles[interval_timestamp]
                    candle["prices"].append(price)
                    if len(candle["prices"]) == 1:  # Premier prix de l'intervalle
                        candle["open"] = price
                    candle["high"] = max(candle["prices"])
                    candle["low"] = min(candle["prices"])
                    candle["close"] = price  # Dernier prix de l'intervalle
            
            except (ValueError, TypeError) as e:
                logger.error(f"Error processing item: {item} - {str(e)}")
                continue
        
        # Convertir en liste de chandeliers
        final_candles = []
        for timestamp, candle in candles.items():
            if len(candle["prices"]) > 0:
                final_candle = {
                    "time": timestamp,
                    "open": candle["open"],
                    "high": candle["high"],
                    "low": candle["low"],
                    "close": candle["close"]
                }
                final_candles.append(final_candle)
                
                # Log pour debug
                price_range = candle["high"] - candle["low"]
                if price_range > 1000:  # Ajuster ce seuil selon vos données
                    logger.warning(f"Large price range detected: {final_candle}")
        
        # Trier par timestamp
        final_candles.sort(key=lambda x: x["time"])
        
        # Logs de debug
        if final_candles:
            logger.info(f"Generated {len(final_candles)} candles")
            logger.info(f"First candle: {final_candles[0]}")
            logger.info(f"Last candle: {final_candles[-1]}")
        
        return JSONResponse(
            content=final_candles,
            status_code=200
        )
        
    except Exception as e:
        logger.error(f"Error in /crypto/{symbol}: {str(e)}")
        logger.error(traceback.format_exc())
        return JSONResponse(
            status_code=500,
            content={"error": str(e)}
        )

@app.get("/test-mongo")
async def test_mongo():
    try:
        # Test de la connexion
        await client.admin.command('ping')
        logger.info("Test ping MongoDB réussi")
        
        # Liste des collections
        collections = await db.list_collection_names()
        logger.info(f"Collections trouvées: {collections}")
        
        # Compte des documents
        count = await collection.count_documents({})
        logger.info(f"Nombre total de documents: {count}")
        
        # Test de lecture
        sample = await collection.find_one()
        logger.info(f"Exemple de document: {sample}")
        
        return {
            "status": "ok",
            "collections": collections,
            "document_count": count,
            "sample_document": sample
        }
    except Exception as e:
        error_msg = f"Erreur test MongoDB: {str(e)}"
        logger.error(error_msg)
        logger.error(traceback.format_exc())
        return {"error": error_msg}
