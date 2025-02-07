#!/bin/bash

if [ "$SPARK_MODE" = "worker" ] && [ ! -z "$SPARK_PYTHON_APP" ]; then
    echo "Starting Python application: $SPARK_PYTHON_APP"
    cd /opt/bitnami/spark/apps
    exec python3 $SPARK_PYTHON_APP
else
    # Démarrage normal de Spark
    exec /opt/bitnami/spark/bin/spark-class org.apache.spark.deploy.$SPARK_MODE
fi
