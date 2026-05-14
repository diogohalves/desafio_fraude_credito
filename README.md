# Desafio Técnico — Pipeline de Dados

Pipeline de ingestão, qualidade e transformação de dados de transações financeiras,
construído com PySpark e Apache Airflow, seguindo a arquitetura Medallion.

---

## Stack

- **PySpark 3.5** — processamento dos dados
- **Apache Airflow 2.10** — orquestração do pipeline
- **Docker + Docker Compose** — containerização
- **PostgreSQL 15** — metadados do Airflow
- **Python 3.12**

---

## Arquitetura

O pipeline segue a arquitetura Medallion com quatro camadas:

```
Raw → Bronze → Silver → Gold
```

| Camada | Descrição |
|--------|-----------|
| Raw    | CSV original — nunca modificado |
| Bronze | Dado bruto em Parquet, sem transformações |
| Silver | Dado limpo e tipado, com flag de qualidade |
| Gold   | Resultados finais das queries analíticas |

### Fluxo da DAG

```
ingest → data_quality → transform → gold_risk_score
                                  → gold_top_addresses
```

Os dois scripts gold rodam em paralelo pois não dependem um do outro.

---

## Estrutura do projeto

```
desafio_localiza/
├── dags/
│   └── pipeline_dag.py
├── src/
│   ├── config/
│   │   ├── spark_config.py
│   │   └── db_config.py
│   ├── ingest.py
│   ├── data_quality.py
│   ├── transform.py
│   ├── gold_risk_score.py
│   └── gold_top_addresses.py
├── data/
│   └── raw/
│   |   └── df_fraud_credit.csv
|   └── bronze/
|   └── silver/
|   └── gold/
├── .env.example
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Como rodar

### Pré-requisitos

- Docker e Docker Compose instalados
- WSL2 (se Windows)

### Passo a passo

**1. Clone o repositório**
```bash
git clone https://github.com/diogohalves/desafio_fraude_credito.git
cd desafio_localiza
```

**2. Configure o ambiente**
```bash
cp .env.example .env
# edite o .env com suas credenciais
```

**3. Coloque o CSV na pasta raw**

Baixe o arquivo `df_fraud_credit.csv` e coloque em `data/raw/`

**4. Suba o ambiente**
```bash
docker compose up airflow-init
docker compose up -d
```

**5. Acesse o Airflow**
```
http://localhost:8080
usuário: admin
senha: admin (ou o que definiu no .env)
```

**6. Dispare a DAG**

Na interface do Airflow, ative e dispare a DAG `pipeline_fraude_credito`.

---

## Data Quality

O script `data_quality.py` varre todas as colunas automaticamente e gera
um relatório em `output/dq_report.json` com:

- Total de registros ingeridos
- Quantidade de registros com anomalia
- Percentual de conformidade
- Detalhamento por coluna (nulls, valores `none`, valores `0`)

---

## Resultados

Após a execução os CSVs de resultado ficam em `data/gold/`:

- `result_risk_score.csv` — regiões ordenadas por média de risk score
- `result_top_addresses.csv` — top 3 receiving addresses por amount

---

## Decisões técnicas

- Registros com problema **não são deletados** — recebem `has_quality_issue = True` na Silver
- Data Quality roda **antes** da limpeza para documentar o estado bruto dos dados