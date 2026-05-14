"""
gold_risk_score.py
------------------
Lê o Silver e gera a tabela com location_region
ordenadas por média de risk_score em ordem decrescente.

Camada: Silver → Gold
"""

import os
from pyspark.sql import functions as F
from config.spark_config import get_spark_session


def gold_risk_score() -> None:
    silver_path = os.getenv("SILVER_PATH")
    gold_path = os.getenv("GOLD_PATH")

    if not silver_path or not gold_path:
        raise EnvironmentError("SILVER_PATH e GOLD_PATH devem estar definidos no .env")

    spark = get_spark_session("desafio_localiza_gold_risk_score")

    try:
        df = spark.read.parquet(silver_path)

        # Considera apenas registros sem problema de qualidade
        df = df.filter(F.col("has_quality_issue") == False)

        # Calcula média de risk_score por location_region em ordem decrescente
        result = (
            df.groupBy("location_region")
            .agg(F.avg("risk_score").alias("avg_risk_score"))
            .orderBy(F.col("avg_risk_score").desc())
        )

        #exibir resultados
        result.show(truncate=False)
        
        os.makedirs(gold_path, exist_ok=True)
        result.toPandas().to_csv(f"{gold_path}/result_risk_score.csv", index=False)

        print(f"Gold risk_score concluído — {result.count()} regiões gravadas")

    except Exception as erro:
        print(f"Erro durante a execução: {erro}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    gold_risk_score()