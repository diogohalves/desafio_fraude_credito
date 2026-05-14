"""
pipeline_dag.py
---------------
DAG principal do pipeline de dados.
Orquestra os scripts seguindo a arquitetura Medallion:

ingest → data_quality → transform → gold_risk_score
                                  → gold_top_addresses (paralelo)

XCom é utilizado para passar metadados de controle entre tasks.
"""

import sys
sys.path.insert(0, '/opt/airflow/src')

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

from ingest import ingest as ingest_fn
from data_quality import data_quality as dq_fn
from transform import transform as transform_fn
from gold_risk_score import gold_risk_score as risk_fn
from gold_top_addresses import gold_top_addresses as top_fn


def run_ingest(**context):
    # Executa a ingestão e publica total de registros via XCom
    total = ingest_fn()
    context['ti'].xcom_push(key='total_records', value=total)


def run_data_quality(**context):
    # Executa o DQ e publica percentual de conformidade via XCom
    conformity = dq_fn()
    context['ti'].xcom_push(key='conformity_pct', value=conformity)


def run_transform(**context):
    # Executa o transform e publica total de registros no Silver via XCom
    total = transform_fn()
    context['ti'].xcom_push(key='total_silver', value=total)


def run_gold_risk_score(**context):
    # Executa a query de risk score por região
    risk_fn()


def run_gold_top_addresses(**context):
    # Executa a query de top 3 receiving addresses
    top_fn()


with DAG(
    dag_id='pipeline_fraude_credito',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@once',
    catchup=False,
    tags=['desafio', 'localiza'],
) as dag:

    task_ingest = PythonOperator(
        task_id='ingest',
        python_callable=run_ingest,
    )

    task_dq = PythonOperator(
        task_id='data_quality',
        python_callable=run_data_quality,
    )

    task_transform = PythonOperator(
        task_id='transform',
        python_callable=run_transform,
    )

    task_gold_risk = PythonOperator(
        task_id='gold_risk_score',
        python_callable=run_gold_risk_score,
    )

    task_gold_top = PythonOperator(
        task_id='gold_top_addresses',
        python_callable=run_gold_top_addresses,
    )

    # Encadeamento — gold_risk e gold_top rodam em paralelo
    task_ingest >> task_dq >> task_transform >> [task_gold_risk, task_gold_top]