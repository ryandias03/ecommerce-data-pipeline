"""DAG diária do pipeline de vendas de e-commerce.

Fluxo: gera dados fake do dia -> cria tabela raw (se não existir) ->
batch load na partição do dia -> limpeza (dedup + validação) via CTAS ->
agregações (receita/ticket médio e ranking de produtos) via CTAS.

Todas as etapas no BigQuery usam batch load ou DDL (CREATE OR REPLACE
TABLE ... AS SELECT), nunca streaming insert ou DML — restrições do
modo Sandbox do BigQuery.
"""
from __future__ import annotations

import sys
from datetime import datetime

from airflow.decorators import dag, task

sys.path.append("/opt/airflow/include/scripts")

SQL_DIR = "/opt/airflow/include/sql"
RAW_DATA_DIR = "/opt/airflow/data/raw"


@dag(
    dag_id="ecommerce_sales_pipeline",
    description="Gera, limpa e agrega dados de vendas de e-commerce no BigQuery (modo Sandbox)",
    schedule="@daily",
    start_date=datetime(2026, 8, 25),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "bigquery", "portfolio"],
)
def ecommerce_sales_pipeline():
    @task
    def generate_sales_data(data_interval_start=None) -> str:
        from generate_sales_data import generate_orders_for_date

        target_date = data_interval_start.date()
        df = generate_orders_for_date(target_date)

        import os

        os.makedirs(RAW_DATA_DIR, exist_ok=True)
        csv_path = os.path.join(RAW_DATA_DIR, f"sales_{target_date.isoformat()}.csv")
        df.to_csv(csv_path, index=False)
        print(f"Gerado {len(df)} pedidos em {csv_path}")
        return csv_path

    @task
    def create_raw_table_if_needed() -> None:
        from bigquery_client import get_client, run_sql_script

        client = get_client()
        run_sql_script(client, f"{SQL_DIR}/create_raw_table.sql")

    @task
    def load_raw_to_bigquery(csv_path: str, data_interval_start=None) -> None:
        from bigquery_client import get_client, load_csv_to_raw_partition

        client = get_client()
        target_date = data_interval_start.date()
        load_csv_to_raw_partition(client, csv_path, target_date)

    @task
    def clean_transform() -> None:
        from bigquery_client import get_client, run_sql_script

        client = get_client()
        run_sql_script(client, f"{SQL_DIR}/clean_transform.sql")

    @task
    def aggregate_daily_metrics() -> None:
        from bigquery_client import get_client, run_sql_script

        client = get_client()
        run_sql_script(client, f"{SQL_DIR}/agg_daily_metrics.sql")

    @task
    def aggregate_top_products() -> None:
        from bigquery_client import get_client, run_sql_script

        client = get_client()
        run_sql_script(client, f"{SQL_DIR}/agg_top_products.sql")

    csv_path = generate_sales_data()
    raw_table_ready = create_raw_table_if_needed()
    loaded = load_raw_to_bigquery(csv_path)
    cleaned = clean_transform()

    raw_table_ready >> loaded
    loaded >> cleaned >> [aggregate_daily_metrics(), aggregate_top_products()]


ecommerce_sales_pipeline()
