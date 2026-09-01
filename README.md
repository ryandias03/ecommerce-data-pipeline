# Pipeline ETL de E-commerce — Airflow + Python + BigQuery

Projeto de portfólio em Engenharia de Dados: pipeline diário que gera dados
de vendas de e-commerce (fake, propositalmente "sujos"), orquestra a coleta
e transformação via **Airflow** (rodando em **Docker**), limpa e agrega os
dados com **SQL** e carrega tudo no **BigQuery**, usando **ADC** (Application
Default Credentials) para autenticação — sem chave JSON de service account.

## Arquitetura

```
Faker (Python) --CSV--> raw_sales_orders (batch load, partição do dia)
                                |
                                v  (CTAS - dedup + validação)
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

- **Dados fake em vez de API pública**: elimina flakiness/rate-limit numa
  DAG diária e permite injetar duplicatas e valores inválidos de propósito,
  para a etapa de limpeza ter o que fazer. A geração usa a data de execução
  como seed — determinística, então reruns/backfills geram o mesmo CSV.
- **Sem streaming insert / sem DML** (restrição do BigQuery Sandbox):
  - a tabela raw é **particionada por dia** (`ingestion_date`) e cada
    execução faz **batch load** direto na partição do dia
    (`raw_sales_orders$YYYYMMDD`, `WRITE_TRUNCATE`) — sobrescreve só aquele
    dia, sem tocar nos demais e sem usar UPDATE/DELETE.
  - toda transformação é `CREATE OR REPLACE TABLE ... AS SELECT` (DDL),
    nunca DML.
  - isso torna o pipeline idempotente: rodar a mesma data duas vezes não
    duplica nem corrompe dados.
- **LocalExecutor** (Postgres + webserver + scheduler, sem Celery/Redis):
  suficiente para uma DAG diária e mais leve para rodar localmente.
- **ADC em vez de service account key**: o container monta (read-only) a
  pasta `gcloud` do seu usuário Windows, então o
  `google-cloud-bigquery` autentica exatamente como no host.

## Pré-requisitos

- Docker Desktop instalado e **rodando**.
- gcloud CLI com ADC configurado (`gcloud auth application-default login`)
  — já feito neste ambiente.
- Projeto GCP em modo Sandbox (`data-eng-portfolio-507319`).

### (Opcional, recomendado) Mover o storage do Docker Desktop para o drive D:

Como o `C:` está com pouco espaço, mova onde o Docker Desktop guarda as
imagens/containers (disco virtual do WSL2):

1. Abra o Docker Desktop → **Settings** → **Resources** → **Advanced**.
2. Em **Disk image location**, clique em **Browse** e escolha uma pasta em
   `D:\` (ex.: `D:\DockerData`).
3. Clique em **Apply & restart**. O Docker Desktop migra os dados existentes
   automaticamente.

Isso é independente da pasta do projeto — os arquivos deste repositório
(DAGs, logs, dados gerados) já ficam em `D:\downloads\projetos\ecommerce-data-pipeline`
porque é aí que o `docker-compose.yaml` está.

## Setup

```bash
cd "D:\downloads\projetos\ecommerce-data-pipeline"
docker compose build
docker compose up airflow-init
docker compose up -d
```

Acesse `http://localhost:8080` (usuário/senha: `airflow` / `airflow`).

### Verificar que a autenticação ADC está funcionando dentro do container

```bash
docker compose exec airflow-scheduler python -c "from google.cloud import bigquery; print(bigquery.Client().project)"
```

Deve imprimir `data-eng-portfolio-507319` sem erro de credencial.

### Rodar o pipeline

Na UI do Airflow, ative (`unpause`) a DAG `ecommerce_sales_pipeline` e
dispare uma execução manual, ou espere o schedule `@daily`. Para gerar
histórico de demonstração, rode um backfill de alguns dias:

```bash
docker compose exec airflow-scheduler airflow dags backfill \
  ecommerce_sales_pipeline \
  -s 2026-08-25 -e 2026-08-31
```

### Conferir os dados no BigQuery

```bash
bq query --use_legacy_sql=false \
  'SELECT * FROM `data-eng-portfolio-507319.ecommerce_sandbox.agg_daily_metrics` ORDER BY order_date'
```

(ou pelo console web do BigQuery)

## Estrutura do projeto

```
dags/ecommerce_sales_pipeline.py   DAG principal (TaskFlow API)
include/scripts/
  generate_sales_data.py           Gerador de dados fake (Faker)
  bigquery_client.py                Helpers de batch load e execução de SQL
include/sql/
  create_raw_table.sql              DDL da tabela raw particionada
  clean_transform.sql               CTAS: dedup + validação
  agg_daily_metrics.sql             CTAS: receita total / ticket médio
  agg_top_products.sql              CTAS: ranking de produtos
data/raw/                           CSVs gerados a cada execução (gitignored)
```

## Limitações do modo Sandbox (BigQuery)

- Tabelas expiram automaticamente em 60 dias.
- Sem streaming insert — só batch load (usado aqui).
- Sem DML (UPDATE/DELETE/MERGE) — todas as escritas são batch load ou CTAS.
- Sem Data Transfer Service — não utilizado neste projeto.
