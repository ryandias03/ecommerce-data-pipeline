"""Helpers para interagir com o BigQuery em modo Sandbox.

Regras do sandbox respeitadas por este módulo:
- Nunca usa streaming insert: toda carga é via `load_table_from_file`
  (batch load job), inclusive para arquivos pequenos.
- Nunca usa DML (UPDATE/DELETE/MERGE): a carga raw sobrescreve apenas a
  partição do dia (`tabela$YYYYMMDD` + WRITE_TRUNCATE), e as
  transformações são sempre `CREATE OR REPLACE TABLE ... AS SELECT`.
  Ambas as abordagens tornam reruns/backfills idempotentes sem DML.
"""
from __future__ import annotations

import os
from datetime import date
from pathlib import Path

from google.cloud import bigquery

RAW_TABLE_SCHEMA = [
    bigquery.SchemaField("order_id", "STRING"),
    bigquery.SchemaField("order_timestamp", "TIMESTAMP"),
    bigquery.SchemaField("customer_id", "STRING"),
    bigquery.SchemaField("customer_state", "STRING"),
    bigquery.SchemaField("product_id", "INTEGER"),
    bigquery.SchemaField("product_name", "STRING"),
    bigquery.SchemaField("category", "STRING"),
    bigquery.SchemaField("quantity", "INTEGER"),
    bigquery.SchemaField("unit_price", "FLOAT"),
    bigquery.SchemaField("discount_pct", "INTEGER"),
    bigquery.SchemaField("payment_method", "STRING"),
    bigquery.SchemaField("ingestion_date", "DATE"),
]


def get_client() -> bigquery.Client:
    project_id = os.environ["GCP_PROJECT_ID"]
    return bigquery.Client(project=project_id)


def get_dataset_id(client: bigquery.Client) -> str:
    dataset_name = os.environ.get("BQ_DATASET", "ecommerce_sandbox")
    return f"{client.project}.{dataset_name}"


def ensure_dataset(client: bigquery.Client) -> str:
    dataset_id = get_dataset_id(client)
    dataset = bigquery.Dataset(dataset_id)
    dataset.location = "US"
    client.create_dataset(dataset, exists_ok=True)
    return dataset_id


def run_sql_script(client: bigquery.Client, sql_path: str | Path) -> None:
    """Executa um script .sql (DDL: CREATE TABLE / CREATE OR REPLACE TABLE AS SELECT). Sem DML."""
    dataset_id = ensure_dataset(client)
    sql_template = Path(sql_path).read_text(encoding="utf-8")
    sql = sql_template.format(dataset_id=dataset_id)

    query_job = client.query(sql)
    query_job.result()
    print(f"Executado com sucesso: {sql_path} (bytes processados: {query_job.total_bytes_processed})")


def load_csv_to_raw_partition(
    client: bigquery.Client,
    csv_path: str | Path,
    target_date: date,
    table_name: str = "raw_sales_orders",
) -> int:
    """Batch load do CSV do dia para a partição `table_name$YYYYMMDD`, truncando só essa partição."""
    dataset_id = ensure_dataset(client)
    partition_suffix = target_date.strftime("%Y%m%d")
    table_id = f"{dataset_id}.{table_name}${partition_suffix}"

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=RAW_TABLE_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(field="ingestion_date"),
    )

    with open(csv_path, "rb") as source_file:
        load_job = client.load_table_from_file(source_file, table_id, job_config=job_config)

    load_job.result()  # aguarda o job de batch load terminar
    print(
        f"Batch load: {load_job.output_rows} linha(s) na partição {partition_suffix} "
        f"de {dataset_id}.{table_name}"
    )
    return load_job.output_rows
