"""
db_config.py
------------
Módulo responsável pelas configurações de conexão com o PostgreSQL.

O PostgreSQL neste projeto é utilizado como banco de metadados do Airflow.
Este módulo centraliza as configurações de conexão, possibilitando que
futuras evoluções do pipeline gravem resultados diretamente no banco
sem necessidade de alterar múltiplos arquivos.

Configurações lidas do ambiente (.env):
    POSTGRES_HOST:     host do banco
    POSTGRES_PORT:     porta do banco
    POSTGRES_DB:       nome do banco
    POSTGRES_USER:     usuário do banco
    POSTGRES_PASSWORD: senha do banco

Nenhuma configuração possui valor padrão — todas são obrigatórias.
O módulo falha explicitamente se alguma variável não estiver definida.
"""

import os


def get_db_config() -> dict:

    required = [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ]

    missing = [var for var in required if not os.getenv(var)]
    if missing:
        raise EnvironmentError(
            f"Variáveis de ambiente obrigatórias não encontradas: {missing}"
        )

    return {
        "host":     os.getenv("POSTGRES_HOST"),
        "port":     os.getenv("POSTGRES_PORT"),
        "database": os.getenv("POSTGRES_DB"),
        "user":     os.getenv("POSTGRES_USER"),
        "password": os.getenv("POSTGRES_PASSWORD"),
    }


def get_jdbc_url() -> str:

    config = get_db_config()

    return (
        f"jdbc:postgresql://{config['host']}:"
        f"{config['port']}/{config['database']}"
    )