import json
from fastapi import FastAPI
from confluent_kafka import Producer, Consumer, KafkaError, KafkaException


app = FastAPI()

KAFKA_BROKER = "kafka:9092"
TOPIC = "crypto_prices"

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

# Données fictives
MOCK_CRYPTO_DATA = [
    {
        "instId": "BTC-USDT",
        "last": "43200.56",
        "high24h": "43500.00",
        "low24h": "42000.32",
        "vol24h": "1234.5678",
        "ts": "1700000000000"
    },
    {
        "instId": "ETH-USDT",
        "last": "3200.45",
        "high24h": "3300.10",
        "low24h": "3100.78",
        "vol24h": "567.2345",
        "ts": "1700000000000"
    },
    {
        "instId": "SOL-USDT",
        "last": "115.32",
        "high24h": "120.00",
        "low24h": "110.50",
        "vol24h": "234.5678",
        "ts": "1700000000000"
    }
]

@app.get("/fetch_crypto")
def fetch_crypto():
    # Send data to Kafka
    messages_sent = 0
    for item in MOCK_CRYPTO_DATA:
        producer.produce(TOPIC, json.dumps(item))
        messages_sent += 1
    
    producer.flush()

    # Create a consumer to verify messages

    consumer = Consumer({
        'bootstrap.servers': 'kafka:9092',
        'group.id': 'crypto_group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'session.timeout.ms': 10000
    })
    
    consumer.subscribe([TOPIC])
    
    # Try to consume messages for a short period
    messages_received = 0
    timeout = 5.0  # 5 seconds timeout
    
    while timeout > 0:
        msg = consumer.poll(1.0)
        if msg is None:
            timeout -= 1.0
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                break
        messages_received += 1
        if messages_received >= messages_sent:
            break
    
    consumer.close()
    
    if messages_received > 0:
        return {
            "message": f"Successfully sent and verified {messages_received} messages in Kafka",
            "status": "success",
            "messages_sent": messages_sent,
            "messages_verified": messages_received
        }
    else:
        return {
            "message": "Messages were sent but could not be verified in Kafka",
            "status": "warning",
            "messages_sent": messages_sent,
            "messages_verified": 0
        }