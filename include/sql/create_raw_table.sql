-- Tabela raw particionada por dia (ingestion_date). A partição de cada
-- execução é sobrescrita via batch load (WRITE_TRUNCATE na partição),
-- o que torna reruns/backfills idempotentes sem usar DML.
CREATE TABLE IF NOT EXISTS `{dataset_id}.raw_sales_orders`
(
  order_id STRING,
  order_timestamp TIMESTAMP,
  customer_id STRING,
  customer_state STRING,
  product_id INT64,
  product_name STRING,
  category STRING,
  quantity INT64,
  unit_price FLOAT64,
  discount_pct INT64,
  payment_method STRING,
  ingestion_date DATE
)
PARTITION BY ingestion_date;
