# Pipeline ETL de E-commerce — Airflow + Python + BigQuery

Projeto de portfólio em Engenharia de Dados: pipeline diário que gera dados
de vendas de e-commerce (simulados, propositalmente "sujos"), orquestra a
carga e a transformação via **Airflow** (rodando em **Docker**), limpa e
agrega os dados com **SQL** e carrega tudo no **BigQuery**, usando **ADC**
(Application Default Credentials) para autenticação — sem chave JSON de
service account.

## Tecnologias

Python (Pandas, Faker), SQL, Apache Airflow, Google BigQuery e Docker.

## Arquitetura

```
Faker (Python) --CSV--> raw_sales_orders (batch load, partição do dia)
                                |
                                v  (CTAS - validação + dedup)
                          stg_sales_clean
                                |
                +---------------+---------------+
                v                               v
        agg_daily_metrics                agg_top_products
   (receita total, ticket médio)   (ranking de produtos por dia)
```

Orquestrado por uma única DAG (`dags/ecommerce_sales_pipeline.py`),
`schedule="@daily"`.

## Por que essas decisões

- **Dados simulados em vez de API pública**: elimina instabilidade e
  rate-limit numa DAG diária e permite injetar duplicatas e valores
  inválidos de propósito, para a etapa de limpeza ter o que fazer. A geração
  usa a data de execução como seed, então reruns e backfills geram os
  mesmos pedidos.
- **Sem streaming insert e sem DML** (restrições do BigQuery Sandbox):
  - a tabela raw é **particionada por dia** (`ingestion_date`) e cada
    execução faz **batch load** direto na partição do dia
    (`raw_sales_orders$YYYYMMDD`, `WRITE_TRUNCATE`), sobrescrevendo só
    aquele dia, sem tocar nos demais.
  - toda transformação é `CREATE OR REPLACE TABLE ... AS SELECT` (DDL).
  - isso torna o pipeline idempotente: rodar a mesma data duas vezes não
    duplica nem corrompe dados.
- **LocalExecutor** (Postgres + webserver + scheduler, sem Celery/Redis):
  suficiente para uma DAG diária e mais leve para rodar localmente.
- **ADC em vez de service account key**: o container monta (somente leitura)
  a pasta `gcloud` do host, então o `google-cloud-bigquery` usa as mesmas
  credenciais da máquina local.

## Pré-requisitos

- Docker Desktop instalado e em execução.
- gcloud CLI com ADC configurado (`gcloud auth application-default login`).
- Projeto no Google Cloud com BigQuery (o modo Sandbox é suficiente).

## Setup

```bash
git clone https://github.com/ryandias03/ecommerce-data-pipeline.git
cd ecommerce-data-pipeline
cp .env.example .env
```

Edite o `.env` com os seus valores:

- `GCP_PROJECT_ID`: ID do seu projeto no Google Cloud.
- `GCLOUD_CONFIG_DIR`: pasta do `gcloud` na sua máquina.

Depois, suba o ambiente:

```bash
docker compose build
docker compose up airflow-init
docker compose up -d
```

Acesse `http://localhost:8080` (usuário/senha locais: `airflow` / `airflow`).

### Verificar a autenticação dentro do container

```bash
docker compose exec airflow-scheduler python -c "from google.cloud import bigquery; print(bigquery.Client().project)"
```

O comando deve imprimir o ID do seu projeto, sem erro de credencial.

### Rodar o pipeline

Na UI do Airflow, ative a DAG `ecommerce_sales_pipeline` e dispare uma
execução manual, ou espere o schedule `@daily`. Para gerar histórico de
demonstração, rode um backfill de alguns dias:

```bash
docker compose exec airflow-scheduler airflow dags backfill \
  ecommerce_sales_pipeline \
  -s 2026-08-25 -e 2026-08-31
```

### Conferir os dados no BigQuery

```bash
bq query --use_legacy_sql=false \
  'SELECT * FROM `seu-projeto-gcp.ecommerce_sandbox.agg_daily_metrics` ORDER BY order_date'
```

Também é possível consultar pelo console web do BigQuery.

## Estrutura do projeto

```
dags/ecommerce_sales_pipeline.py   DAG principal (TaskFlow API)
include/scripts/
  generate_sales_data.py           Gerador de dados simulados (Faker)
  bigquery_client.py               Helpers de batch load e execução de SQL
include/sql/
  create_raw_table.sql             DDL da tabela raw particionada
  clean_transform.sql              CTAS: validação + dedup
  agg_daily_metrics.sql            CTAS: receita total / ticket médio
  agg_top_products.sql             CTAS: ranking de produtos
data/raw/                          CSVs gerados a cada execução (gitignored)
```

## Limitações do modo Sandbox (BigQuery)

- Tabelas expiram automaticamente em 60 dias.
- Sem streaming insert — só batch load (usado aqui).
- Sem DML (UPDATE/DELETE/MERGE) — todas as escritas são batch load ou CTAS.
- Sem Data Transfer Service — não utilizado neste projeto.
