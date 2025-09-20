# src/pipeline/pipeline.py
import logging
from pyspark.sql import SparkSession
from src.io_utils.data_handler import DataHandler
from src.processing.transformations import Transformation
import src.config.settings as settings

# Configuração centralizada do logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


class Pipeline:
    """
    Encapsula a lógica de execução do pipeline de dados.
    As dependências são injetadas para facilitar os testes e a manutenção.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.data_handler = DataHandler(self.spark)
        self.transformer = Transformation()

    def run(self):
        """
        Executa o pipeline completo: carga, transformação, e salvamento.
        """
        logging.info("Pipeline iniciado...")

        # Carga de Dados
        logging.info("Carregando dados de pagamentos e pedidos...")
        df_pagamentos = self.data_handler.handler_Pagamentos(
            settings.PAGAMENTOS_PATH, self.spark
        )
        df_pedidos = self.data_handler.handler_Pedidos(
            settings.PEDIDOS_PATH, self.spark
        )

        # Transformações
        logging.info("Aplicando transformações...")

        resultado_final_df = self.transformer.join_pedidos_pagamentos_2025(
            df_pedidos, df_pagamentos
        )

        # Exibição e Salvamento
        logging.info("Salvando resultado em formato Parquet...")
        self.data_handler.write_parquet(resultado_final_df, settings.OUTPUT_PATH)

        logging.info("Pipeline concluído com sucesso!")
