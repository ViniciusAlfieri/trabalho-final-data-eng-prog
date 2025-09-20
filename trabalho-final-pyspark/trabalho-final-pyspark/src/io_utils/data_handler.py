# src/io_utils/data_handler.py
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType,
    BooleanType,
    IntegerType,
)
from datetime import datetime

# Configuração centralizada do logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


class DataHandler:
    """
    Classe responsável pela leitura (input) e escrita (output) de dados.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def handler_Pagamentos(self, folder_path_pagamentos, spark):
        schema_pagamento = StructType(
            [
                StructField("id_pedido", StringType(), True),
                StructField("forma_pagamento", StringType(), True),
                StructField("valor_pagamento", DoubleType(), True),
                StructField("status", BooleanType(), True),
                StructField(
                    "data_processamento", StringType(), True
                ),  # could also be TimestampType
                StructField(
                    "avaliacao_fraude",
                    StructType(
                        [
                            StructField("fraude", BooleanType(), True),
                            StructField("score", DoubleType(), True),
                        ]
                    ),
                ),
            ]
        )

        df_pagamentos = spark.read.schema(schema_pagamento).json(
            folder_path_pagamentos + "/*.json.gz"
        )

        return df_pagamentos

    def handler_Pedidos(self, folder_path_pedidos, spark):
        schema_pedidos = StructType(
            [
                StructField("ID_PEDIDO", StringType(), False),  # UUID string
                StructField("PRODUTO", StringType(), True),  # product name
                StructField("VALOR_UNITARIO", DoubleType(), True),  # numeric price
                StructField("QUANTIDADE", IntegerType(), True),  # integer quantity
                StructField("DATA_CRIACAO", TimestampType(), True),  # ISO datetime
                StructField("UF", StringType(), True),  # 2-letter state code
                StructField("ID_CLIENTE", IntegerType(), True),  # integer ID
            ]
        )

        df_pedidos = (
            spark.read.option("header", "true")
            .option("delimiter", ";")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .schema(schema_pedidos)
            .csv(folder_path_pedidos + "/*.csv.gz")
        )

        return df_pedidos

    def write_parquet(self, df: DataFrame, folder_path_save_parquet: str):
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        path = folder_path_save_parquet + f"/relatorio {timestamp}.parquet"
        df.write.parquet(path)
        print(f"Dados salvos com sucesso em: {path}")
