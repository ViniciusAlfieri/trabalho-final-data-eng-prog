# tests/test_transformations.py
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, FloatType, LongType
from src.processing.transformations import Transformation
from src.io_utils import data_handler
import src.config.settings as settings

@pytest.fixture(scope="session")
def spark_session():
    """
    Cria uma SparkSession para ser usada em todos os testes.
    A sessão é finalizada automaticamente ao final da execução dos testes.
    """
    spark = SparkSession.builder \
        .appName("PySpark Unit Tests") \
        .master("local[*]") \
        .getOrCreate()
    yield spark
    spark.stop()

def test_total_pedidos(spark_session):
    dh = data_handler.DataHandler(spark_session)

    # 2. Act (Executar a função a ser testada)
    df_resultado = dh.handler_Pedidos(settings.PEDIDOS_PATH, spark_session)

    assert df_resultado.count() > 0


def test_total_pagamentos(spark_session):
    dh = data_handler.DataHandler(spark_session)

    # 2. Act (Executar a função a ser testada)
    df_resultado = dh.handler_Pagamentos(settings.PAGAMENTOS_PATH, spark_session)

    assert df_resultado.count() > 0