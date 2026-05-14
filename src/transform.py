"""
transform.py
------------
Lê o Bronze, aplica limpeza e tipagem dos dados.
Registros com problema são mantidos e identificados
com a coluna has_quality_issue = True.

Camada: Bronze → Silver
"""

import os
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, NumericType
from config.spark_config import get_spark_session


def transform() -> None:
    bronze_path = os.getenv("BRONZE_PATH")
    silver_path = os.getenv("SILVER_PATH")

    if not bronze_path or not silver_path:
        raise EnvironmentError("BRONZE_PATH e SILVER_PATH devem estar definidos no .env")

    spark = get_spark_session("desafio_localiza_transform")

    try:
        df = spark.read.parquet(bronze_path)

        # Detecta automaticamente colunas numéricas e substitui 'none' por null
        numeric_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]
        df = df.replace("none", None, subset=numeric_cols)

        # Converte tipos
        df = df.withColumn("risk_score", F.col("risk_score").cast(FloatType()))
        df = df.withColumn("amount", F.col("amount").cast(FloatType()))
        df = df.withColumn("timestamp", F.to_timestamp(F.from_unixtime(F.col("timestamp"))))

        # Marca registros com algum problema de qualidade
        df = df.withColumn(
            "has_quality_issue",
            F.col("risk_score").isNull() |
            F.col("amount").isNull() |
            (F.col("location_region") == "0")
        )

        df.write.mode("overwrite").parquet(silver_path)

        total = df.count()
        print(f"Transform concluído — {df.count()} registros gravados no Silver")
        return total
   
    except Exception as erro:
        print(f"Erro durante a execução: {erro}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    transform()