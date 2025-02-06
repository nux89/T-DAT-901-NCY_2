FROM apache/spark:3.2.1

WORKDIR /app

USER root

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["spark-submit", "consumer.py"]