import os
from kafka_consumer import KafkaProcessor
from metrics_analyzer import CryptoAnalysisPipeline

if __name__ == "__main__":
    app_type = os.environ.get('SPARK_PYTHON_APP', 'main.py')
    
    try:
        if app_type == 'metrics_analyzer.py':
            print("Starting Metrics Analysis Pipeline...")
            pipeline = CryptoAnalysisPipeline()
            pipeline.run_pipeline(timeframes=["1h", "4h", "1d"])
        else:
            print("Starting Kafka Processing Pipeline...")
            processor = KafkaProcessor()
            processor.process_stream()
    except Exception as e:
        print(f"Error in main: {str(e)}")
        raise
