# src/main.py
import logging
from src.spark_session.spark_session import SparkSessionManager
from src.pipeline.pipeline import Pipeline

# A configuração do logging também pode ser feita aqui
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


def main():
    """
    Função principal que configura e executa o pipeline,
    com tratamento de erros.
    """
    spark = None  # Inicializa a variável spark
    try:
        spark = SparkSessionManager.get_spark_session(
            "Análise de Pedidos com DI e Logging"
        )

        pipeline = Pipeline(spark)
        pipeline.run()

    except Exception as e:
        logging.error(f"Ocorreu um erro inesperado na execução do programa: {e}")
    finally:
        if spark:
            spark.stop()
            logging.info("Sessão Spark finalizada.")


if __name__ == "__main__":
    main()
