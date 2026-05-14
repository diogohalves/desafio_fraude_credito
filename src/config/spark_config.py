"""
spark_config.py
---------------
Módulo responsável pela criação e configuração da SparkSession.

Todos os scripts do pipeline (ingest, clean, transform, data_quality)
devem obter a sessão Spark exclusivamente por meio deste módulo,
garantindo configuração centralizada e consistente em todo o projeto.

Configurações lidas do ambiente (.env):
    SPARK_MASTER: endereço do master Spark (padrão: local[*])
"""

import os
from pyspark.sql import SparkSession


#Cria e retorna uma SparkSession configurada para o pipeline.
def get_spark_session(app_name: str) -> SparkSession:

    # Lê o master do ambiente — local[*] usa todos os cores disponíveis
    spark_master = os.getenv("SPARK_MASTER", "local[*]")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(spark_master)
        # Reduz partições de shuffle: padrão 200 é excessivo para ~1M linhas
        .config("spark.sql.shuffle.partitions", "4")
        # Desliga a UI web do Spark — desnecessária em ambiente de pipeline
        .config("spark.ui.enabled", "false")
        # Usa algoritmo v2 do committer — evita rename de arquivos temporários
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        # Desativa execução especulativa — evita race condition nos arquivos temp
        .config("spark.speculation", "false")
        
        .config("spark.sql.parquet.mergeSchema", "false")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
        .getOrCreate()
    )

    # Suprime logs INFO do Spark, mantendo apenas WARN e ERROR nos logs do Airflow
    spark.sparkContext.setLogLevel("WARN")

    return spark