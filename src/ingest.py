"""
ingest.py
---------
Lê o CSV da camada Raw e persiste na camada Bronze em formato Parquet.
Camada: Raw → Bronze
"""

import os
from config.spark_config import get_spark_session


def ingest() -> None:
    # Lê caminhos do ambiente
    raw_path = os.getenv("RAW_CSV_PATH")
    bronze_path = os.getenv("BRONZE_PATH")

    if not raw_path or not bronze_path:
        raise EnvironmentError("RAW_CSV_PATH e BRONZE_PATH devem estar definidos no .env")

    spark = get_spark_session("desafio_localiza_ingest")

    try:
        # Lê o CSV inferindo schema e grava como Parquet no Bronze
        df = spark.read.csv(raw_path, header=True, inferSchema=True)
        df.write.mode("overwrite").parquet(bronze_path)

        total = df.count()
        print(f"Ingestão concluída — {df.count()} registros gravados no Bronze")
        return total

    except Exception as erro:
        print(f"Erro durante a execução: {erro}")
        raise
    
    finally:
        spark.stop()


if __name__ == "__main__":
    ingest()