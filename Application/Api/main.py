import time
import os
import requests
import logging
import threading
import json
import pandas as pd  # Ajout de l'import pour pandas
from kafka import KafkaProducer  # Ajout de KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError

# Initialisation du logger
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def wait_for_kafka():
    max_retries = 30
    retry_interval = 2
    retries = 0
    
    while retries < max_retries:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVER,
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            )
            producer.close()
            logger.info("✅ Connexion à Kafka établie")
            return True
        except Exception as e:
            logger.warning(f"⏳ En attente de Kafka... ({retries}/{max_retries})")
            retries += 1
            time.sleep(retry_interval)
    
    logger.error("❌ Impossible de se connecter à Kafka après plusieurs tentatives")
    return False

# Attente de la disponibilité de Kafka
KAFKA_SERVER = os.environ.get("KAFKA__BOOTSTRAP_SERVERS", "localhost:9092")
if not wait_for_kafka():
    exit(1)

# Configuration du producer Kafka avec des timeouts plus longs
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
    acks='all',
    retries=5,
    retry_backoff_ms=1000,
    request_timeout_ms=60000,
    max_block_ms=60000,
    api_version_auto_timeout_ms=60000
)

ENDPOINT = 'https://www.okx.com/api/v5/market/tickers?instType=SPOT'
INTERVAL_SECONDS = 30

while True:
    logger.info("📡 Récupération des données depuis l'API OKX...")
    
    try:
        response = requests.get(ENDPOINT, timeout=10)  # Timeout pour éviter les blocages
        response.raise_for_status()
        data = response.json()
        df = pd.DataFrame(data['data'])
        
        # Conversion des colonnes en types appropriés
        float_cols = ['last', 'lastSz', 'askPx', 'askSz', 'bidPx', 'bidSz', 
                      'open24h', 'high24h', 'low24h', 'volCcy24h', 'vol24h']
        
        for col in float_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
            
        # Conversion de 'ts' en datetime (millisecondes)
        df['ts'] = pd.to_datetime(pd.to_numeric(df['ts'], errors='coerce')/1000, unit='s', errors='coerce')
        
        # Conversion des colonnes 'sodUtc0' et 'sodUtc8' en float
        df['sodUtc0'] = pd.to_numeric(df['sodUtc0'], errors='coerce')
        df['sodUtc8'] = pd.to_numeric(df['sodUtc8'], errors='coerce')
        
        # Envoi des données vers le broker Kafka dans le topic 'currencies'
        records = df.to_dict(orient='records')
        
        try:
            future = producer.send('currencies', records)
            future.get(timeout=60)  # Attendre la confirmation avec timeout
            producer.flush()
            logger.info("✅ Données envoyées au topic 'currencies' sur Kafka")
        except KafkaTimeoutError as ke:
            logger.error(f"⚠️ Timeout Kafka : {ke}")
            producer.flush()  # Forcer le flush en cas de timeout
        except KafkaError as ke:
            logger.error(f"⚠️ Erreur Kafka : {ke}")
            
    except requests.exceptions.RequestException as e:
        logger.error(f"❌ Erreur lors de la récupération des données : {e}")
    except json.JSONDecodeError:
        logger.error("❌ Erreur : La réponse de l'API n'est pas un JSON valide.")
    
    time.sleep(INTERVAL_SECONDS)