from fastapi import FastAPI
from kafka import KafkaProducer

app = FastAPI()

# Configuration du producteur Kafka
producer = KafkaProducer(bootstrap_servers='kafka:9092')

@app.get("/")
def read_root():
    return {"Hello": "World"}

@app.post("/send")
def send_message(message: str):
    producer.send('default_topic', message.encode())
    producer.flush()
    return {"status": "Message sent"}
