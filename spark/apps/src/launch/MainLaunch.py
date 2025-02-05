import sys
sys.path.append("/opt/bitnami/spark/apps/src")  # 🔥 Correction du chemin

from config.SparkSessionCustom import SparkSessionCustom
from launch.currencies.datamart.CurrenciesDatamart import CurrenciesDatamart
from launch.currencies.preprocess.CurrenciesRawDataPreprocess import CurrenciesRawDataPreprocess
from launch.currencies.analyze.CurrenciesFunctionalDataAnalyze import CurrenciesFunctionalDataAnalyze
# from launch.exchanges.preprocess.ExchangesRawDataPreprocess import ExchangesRawDataPreprocess
# from launch.exchanges.analyze.ExchangesFunctionalDataAnalyze import ExchangesFunctionalDataAnalyze
# from launch.exchanges.datamart.ExchangesDatamart import ExchangesDatamart


class MainLaunch(SparkSessionCustom):

    def __init__(self):
        super().__init__()
        self.currencies_raw_data_preprocess = CurrenciesRawDataPreprocess(self.spark)
        self.currencies_functional_data_analyze = CurrenciesFunctionalDataAnalyze(self.spark)
        self.currencies_datamart = CurrenciesDatamart(self.spark)

        # self.exchanges_raw_data_preprocess = ExchangesRawDataPreprocess(self.spark)
        # self.exchanges_functional_data_analyze = ExchangesFunctionalDataAnalyze(self.spark)

    def start(self):
        self.currencies_raw_data_preprocess.start()
        self.currencies_functional_data_analyze.start()
        self.currencies_datamart.start()

        # self.exchanges_raw_data_preprocess.start()
        # self.exchanges_functional_data_analyze.start()

        self.spark.streams.awaitAnyTermination()
