# src/processing/transformations.py
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class Transformation:
    """
    Classe que contém as transformações e regras de negócio da aplicação.
    """

    def join_pedidos_pagamentos_2025(
        self, df_pedidos: DataFrame, df_pagamentos: DataFrame
    ) -> DataFrame:
        ped = df_pedidos.withColumn(
            "ID_PEDIDO_norm1", F.lower(F.trim(F.col("ID_PEDIDO")))
        ).filter(F.col("ID_PEDIDO").isNotNull())

        pag = df_pagamentos.withColumn(
            "id_pedido_norm2", F.lower(F.trim(F.col("id_pedido")))
        ).filter(F.col("id_pedido").isNotNull())

        df_merged = ped.join(
            pag, ped.ID_PEDIDO_norm1 == pag.id_pedido_norm2, how="inner"
        )

        # Immediately select a clean, de-duplicated projection (NO qualifiers afterward)
        df_relatorio = df_merged.select(
            F.col("ID_PEDIDO_norm1").alias("ID_PEDIDO"),
            F.col("UF").alias("UF"),
            F.col("forma_pagamento").alias("forma_pagamento"),
            F.col("valor_pagamento").alias("valor_pagamento"),
            F.col("DATA_CRIACAO").alias("DATA_CRIACAO"),
            F.col("status").alias("status"),
            F.col("avaliacao_fraude.fraude").alias("fraude"),
        )

        # Now filter & order using the projected names (no ped./pag. here)
        cutoff = F.to_timestamp(F.lit("2025-01-01 00:00:00"))
        df_relatorio = df_relatorio.filter(
            (~F.col("status")) & (~F.col("fraude")) & (F.col("DATA_CRIACAO") > cutoff)
        ).orderBy(F.col("UF").asc(), F.col("forma_pagamento"), F.col("DATA_CRIACAO"))

        df_relatorio = df_relatorio.select(
            F.col("ID_PEDIDO").alias("ID_PEDIDO"),
            F.col("UF").alias("UF"),
            F.col("forma_pagamento").alias("forma_pagamento"),
            F.col("valor_pagamento").alias("valor_pagamento"),
            F.col("DATA_CRIACAO").alias("DATA_CRIACAO"),
        ).orderBy(F.col("UF").asc(), F.col("forma_pagamento"), F.col("DATA_CRIACAO"))
        return df_relatorio
