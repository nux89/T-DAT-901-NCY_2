FROM bitnami/spark:latest

USER root

# System dependencies installation
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        netcat-openbsd \
        python3-pip && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Python dependencies installation
RUN pip3 install --no-cache-dir \
    influxdb-client \
    pyspark \
    kafka-python \
    pandas

# Copy application code
COPY ./src /opt/bitnami/spark/apps/src
COPY ./main.py /opt/bitnami/spark/apps/main.py

# Environment configuration
ENV SPARK_MASTER_HOST=spark-master \
    SPARK_MASTER_PORT=7077 \
    SPARK_MASTER_WEBUI_PORT=8080 \
    SPARK_MODE=master \
    PYTHONPATH=/opt/bitnami/spark/apps/src

EXPOSE 7077 8080

# Switch back to non-root user
USER 1001

# Default command
CMD ["/opt/bitnami/spark/bin/spark-submit", "/opt/bitnami/spark/apps/main.py"]
