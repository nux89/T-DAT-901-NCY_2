from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, avg, stddev, max, min, expr, lag, lead,
    date_format, year, month, day, hour, minute, lit, struct, udf, first, last
)
from pyspark.sql.types import *
from pyspark.sql.window import Window
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import pandas_ta as ta
from typing import List, Dict

class CryptoAnalysisPipeline:
    def __init__(self, 
                 input_path="/opt/bitnami/spark/data/currencies",
                 output_base_path="/opt/bitnami/spark/data/analysis"):
        self.spark = SparkSession.builder \
            .appName("CryptoAnalysisPipeline") \
            .config("spark.driver.memory", "4g") \
            .config("spark.executor.memory", "4g") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.shuffle.partitions", "200") \
            .config("spark.driver.extraClassPath", "/opt/bitnami/spark/jars/*") \
            .config("spark.executor.extraClassPath", "/opt/bitnami/spark/jars/*") \
            .getOrCreate()
        
        self.input_path = input_path
        self.output_base_path = output_base_path
        self.candle_schema = None
        self.technical_schema = None
        self.setup_schemas()

    def setup_schemas(self):
        """Définit les schémas pour les différentes métriques"""
        print("Setting up schemas...")
        self.candle_schema = StructType([
            StructField("timestamp", TimestampType(), False),
            StructField("symbol", StringType(), False),
            StructField("open", DoubleType(), False),
            StructField("high", DoubleType(), False),
            StructField("low", DoubleType(), False),
            StructField("close", DoubleType(), False),
            StructField("volume", DoubleType(), False),
            StructField("year", IntegerType(), False),
            StructField("month", IntegerType(), False),
            StructField("day", IntegerType(), False),
            StructField("hour", IntegerType(), False),
            StructField("minute", IntegerType(), True)  # Colonne minute ajoutée (nullable)
        ])

        self.technical_schema = StructType([
            StructField("timestamp", TimestampType(), False),
            StructField("symbol", StringType(), False),
            StructField("sma_7", DoubleType(), True),
            StructField("sma_25", DoubleType(), True),
            StructField("sma_99", DoubleType(), True),
            StructField("ema_9", DoubleType(), True),
            StructField("ema_21", DoubleType(), True),
            StructField("macd", DoubleType(), True),
            StructField("macd_signal", DoubleType(), True),
            StructField("macd_hist", DoubleType(), True),
            StructField("rsi", DoubleType(), True),
            StructField("bb_upper", DoubleType(), True),
            StructField("bb_lower", DoubleType(), True),
            StructField("bb_middle", DoubleType(), True),
            StructField("year", IntegerType(), False),
            StructField("month", IntegerType(), False),
            StructField("day", IntegerType(), False),
            StructField("hour", IntegerType(), False),
            StructField("minute", IntegerType(), True)  # Colonne minute ajoutée
        ])
        print("Schemas setup completed")

    def calculate_technical_indicators_udf(self, pdf: pd.DataFrame) -> pd.DataFrame:
        """UDF pour calculer les indicateurs techniques"""
        try:
            # S'assurer que les données sont triées par timestamp
            pdf = pdf.sort_values('timestamp')
            
            # Conversion de la colonne close en float64
            pdf['close'] = pdf['close'].astype('float64')
            
            # Préparer le DataFrame résultat avec toutes les colonnes requises
            result = pd.DataFrame({
                'timestamp': pd.to_datetime(pdf['timestamp']),
                'symbol': pdf['symbol'],
                'year': pdf['year'],
                'month': pdf['month'],
                'day': pdf['day'],
                'hour': pdf['hour'],
                'minute': pdf['minute']  # Ajout de la colonne minute
            })

            # Calcul des indicateurs techniques
            result['sma_7'] = pdf['close'].rolling(window=7, min_periods=1).mean().astype('float64')
            result['sma_25'] = pdf['close'].rolling(window=25, min_periods=1).mean().astype('float64')
            result['sma_99'] = pdf['close'].rolling(window=99, min_periods=1).mean().astype('float64')
            result['ema_9'] = pdf['close'].ewm(span=9, adjust=False, min_periods=1).mean().astype('float64')
            result['ema_21'] = pdf['close'].ewm(span=21, adjust=False, min_periods=1).mean().astype('float64')

            # MACD
            exp1 = pdf['close'].ewm(span=12, adjust=False).mean()
            exp2 = pdf['close'].ewm(span=26, adjust=False).mean()
            result['macd'] = (exp1 - exp2).astype('float64')
            result['macd_signal'] = result['macd'].ewm(span=9, adjust=False).mean().astype('float64')
            result['macd_hist'] = (result['macd'] - result['macd_signal']).astype('float64')

            # RSI
            delta = pdf['close'].diff()
            gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
            loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
            rs = gain / loss
            result['rsi'] = (100 - (100 / (1 + rs))).astype('float64')

            # Bollinger Bands
            sma = pdf['close'].rolling(window=20).mean()
            std = pdf['close'].rolling(window=20).std()
            result['bb_upper'] = (sma + (std * 2)).astype('float64')
            result['bb_middle'] = sma.astype('float64')
            result['bb_lower'] = (sma - (std * 2)).astype('float64')

            # Remplissage des valeurs NaN
            numeric_columns = result.select_dtypes(include=['float64']).columns
            result[numeric_columns] = result[numeric_columns].fillna(0.0)
            
            # Conversion des colonnes temporelles en int32
            result['year'] = result['year'].astype('int32')
            result['month'] = result['month'].astype('int32')
            result['day'] = result['day'].astype('int32')
            result['hour'] = result['hour'].astype('int32')
            result['minute'] = result['minute'].astype('int32')

            return result

        except Exception as e:
            print(f"Error in calculate_technical_indicators_udf: {str(e)}")
            return pd.DataFrame()

    def process_single_timeframe(self, df, timeframe: str):
        """Traite les données pour un timeframe spécifique"""
        try:
            # Définition de la durée de fenêtre en fonction du timeframe
            window_duration = {
                "5m": "5 minutes",
                "30m": "30 minutes",
                "1h": "1 hour",
                "4h": "4 hours",
                "1d": "1 day"
            }.get(timeframe, "1 hour")

            print(f"Creating candles for {timeframe} timeframe")
            print("Input DataFrame schema:")
            df.printSchema()
            
            # Création des bougies via agrégation Spark
            candles = df.groupBy(
                window(df.ts, window_duration),
                df.instId
            ).agg(
                first("last").alias("open"),
                max("last").alias("high"),
                min("last").alias("low"),
                last("last").alias("close"),
                expr("sum(cast(vol24h as double))").alias("volume")
            )

            # Extraction des colonnes de date/heure, y compris la minute
            candles = candles.select(
                col("window.start").alias("timestamp"),
                col("instId").alias("symbol"),
                "open", "high", "low", "close", "volume",
                year(col("window.start")).alias("year"),
                month(col("window.start")).alias("month"),
                day(col("window.start")).alias("day"),
                hour(col("window.start")).alias("hour"),
                minute(col("window.start")).alias("minute")
            )

            print(f"Created candles for {timeframe} timeframe")
            print("Output candles schema:")
            candles.printSchema()
            print("Sample data:")
            candles.show(5, truncate=False)
            
            return candles
            
        except Exception as e:
            print(f"Error in process_single_timeframe for {timeframe}: {str(e)}")
            raise

    def write_partitioned_data(self, df, path: str, partition_cols: List[str]):
        """Écrit les données en format parquet partitionné"""
        df.write.mode("overwrite") \
            .partitionBy(partition_cols) \
            .parquet(path)

    def run_pipeline(self, timeframes: List[str] = ["5m", "30m", "1h", "4h", "1d"]):
        """Exécute le pipeline complet d'analyse"""
        try:
            print("Starting pipeline execution")
            print(f"Reading source data from {self.input_path}")
            
            # Lecture des données sources
            source_df = self.spark.read.parquet(self.input_path)
            
            for timeframe in timeframes:
                print(f"\nProcessing timeframe {timeframe}")
                
                # Création des bougies
                candles_df = self.process_single_timeframe(source_df, timeframe)
                print(f"Candles created for {timeframe}")
                
                # Calcul des indicateurs techniques
                print(f"Computing technical indicators for {timeframe}")
                
                # Conversion en Pandas DataFrame pour le calcul des indicateurs
                pandas_df = candles_df.toPandas()
                
                # Grouper par symbole
                grouped = pandas_df.groupby("symbol")
                result_dfs = []
                
                for symbol, group in grouped:
                    try:
                        # Calculer les indicateurs pour chaque groupe
                        result = self.calculate_technical_indicators_udf(group)
                        result_dfs.append(result)
                    except Exception as e:
                        print(f"Error processing symbol {symbol}: {str(e)}")
                
                # Combiner tous les résultats
                if result_dfs:
                    final_pandas_df = pd.concat(result_dfs, ignore_index=True)
                    
                    # Réordonner les colonnes pour correspondre à l'ordre du technical_schema
                    final_pandas_df = final_pandas_df[
                        [
                            "timestamp",
                            "symbol",
                            "sma_7",
                            "sma_25",
                            "sma_99",
                            "ema_9",
                            "ema_21",
                            "macd",
                            "macd_signal",
                            "macd_hist",
                            "rsi",
                            "bb_upper",
                            "bb_lower",
                            "bb_middle",
                            "year",
                            "month",
                            "day",
                            "hour",
                            "minute"
                        ]
                    ]
                    
                    # Conversion en Spark DataFrame
                    technical_df = self.spark.createDataFrame(final_pandas_df, self.technical_schema)
                    
                    print(f"Technical indicators computed for {timeframe}")
                    print("Technical indicators schema:")
                    technical_df.printSchema()
                    print("Sample technical indicators:")
                    technical_df.show(5, truncate=False)
                    
                    # Définition des chemins de sortie
                    candles_output_path = f"{self.output_base_path}/candles_{timeframe}"
                    technical_output_path = f"{self.output_base_path}/technical_{timeframe}"
                    
                    # Définition des colonnes de partition en fonction du timeframe
                    partition_cols = ["symbol", "year", "month", "day"]
                    if timeframe in ["1h", "4h"]:
                        partition_cols.append("hour")
                    elif timeframe in ["5m", "30m"]:
                        partition_cols.extend(["hour", "minute"])
                    
                    print(f"Writing candles to {candles_output_path}")
                    self.write_partitioned_data(candles_df, candles_output_path, partition_cols)
                    
                    print(f"Writing technical indicators to {technical_output_path}")
                    self.write_partitioned_data(technical_df, technical_output_path, partition_cols)
                else:
                    print(f"No technical indicators computed for {timeframe}")
                
        except Exception as e:
            print(f"Error in pipeline: {str(e)}")
            raise
        finally:
            self.spark.stop()

if __name__ == "__main__":
    pipeline = CryptoAnalysisPipeline()
    pipeline.run_pipeline(timeframes=["5m", "30m", "1h", "4h", "1d"])