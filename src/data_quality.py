"""
data_quality.py
---------------
Lê Bronze, varre todas as colunas em busca de anomalias
e salva um relatório JSON em output/dq_report.json.

Camada: Bronze → relatório
"""

import os
import json
from pyspark.sql import functions as F
from config.spark_config import get_spark_session


def data_quality() -> None:
    bronze_path = os.getenv("BRONZE_PATH")
    dq_report_path = os.getenv("DQ_REPORT_PATH")

    if not bronze_path or not dq_report_path:
        raise EnvironmentError("BRONZE_PATH e DQ_REPORT_PATH devem estar definidos no .env")

    spark = get_spark_session("desafio_localiza_data_quality")

    try:
        df = spark.read.parquet(bronze_path)
        total = df.count()

        # Varre cada coluna contando nulos, 'none' e '0'
        column_checks = {}
        for col in df.columns:
            nulls = df.filter(F.col(col).isNull()).count()
            nones = df.filter(F.col(col).cast("string") == "none").count()
            zeros = df.filter(F.col(col).cast("string") == "0").count()
            issues = nulls + nones + zeros
            column_checks[col] = {
                "nulls": nulls,
                "none_string": nones,
                "zero_string": zeros,
                "total_issues": issues,
                "issue_rate_pct": round((issues / total) * 100, 2) if total > 0 else 0,
            }

        # Conta linhas com pelo menos uma anomalia
        condition = F.lit(False)
        for col in df.columns:
            condition = condition | (
                F.col(col).isNull() |
                (F.col(col).cast("string") == "none") |
                (F.col(col).cast("string") == "0")
            )
        total_issues = df.filter(condition).count()

        report = {
            "total_records": total,
            "records_with_issues": total_issues,
            "conformity_pct": round(((total - total_issues) / total) * 100, 2),
            "columns": column_checks,
        }

        # Salva o relatório em JSON
        os.makedirs(os.path.dirname(dq_report_path), exist_ok=True)
        with open(dq_report_path, "w") as f:
            json.dump(report, f, indent=2)

        print(f"Data Quality concluído — conformidade: {report['conformity_pct']}%")
        print(f"Relatório salvo em: {dq_report_path}")
        return report['conformity_pct']
    
    except Exception as erro:
        print(f"Erro durante a execução: {erro}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    data_quality()