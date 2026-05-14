"""
gold_top_addresses.py
---------------------
Lê o Silver e gera a tabela com os 3 receiving_address
com maior amount, considerando apenas a transação mais
recente do tipo 'sale' de cada receiving_address.

Camada: Silver → Gold
"""

import os
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from config.spark_config import get_spark_session


def gold_top_addresses() -> None:
    silver_path = os.getenv("SILVER_PATH")
    gold_path = os.getenv("GOLD_PATH")

    if not silver_path or not gold_path:
        raise EnvironmentError("SILVER_PATH e GOLD_PATH devem estar definidos no .env")

    spark = get_spark_session("desafio_localiza_gold_top_addresses")

    try:
        df = spark.read.parquet(silver_path)

        # Considera apenas registros sem problema de qualidade e do tipo 'sale'
        df = df.filter(
            (F.col("has_quality_issue") == False) &
            (F.col("transaction_type") == "sale")
        )

        # Para cada receiving_address pega apenas a transação mais recente
        window = Window.partitionBy("receiving_address").orderBy(F.col("timestamp").desc())
        df = df.withColumn("rn", F.row_number().over(window)).filter(F.col("rn") == 1)

        # Ordena por amount e pega os 3 maiores
        result = (
            df.select("receiving_address", "amount", "timestamp")
            .orderBy(F.col("amount").desc())
            .limit(3)
        )

        #exibir resultados
        result.show(truncate=False)

        os.makedirs(gold_path, exist_ok=True)
        result.toPandas().to_csv(f"{gold_path}/result_top_addresses.csv", index=False)

        print(f"Gold top addresses concluído — top 3 receiving_address gravados")

    except Exception as erro:
        print(f"Erro durante a execução: {erro}")
        raise
    
    finally:
        spark.stop()


if __name__ == "__main__":
    gold_top_addresses()