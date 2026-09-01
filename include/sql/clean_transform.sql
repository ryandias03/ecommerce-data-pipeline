-- Camada staging: remove linhas inválidas e depois duplicatas exatas do raw.
-- CTAS (DDL) em vez de UPDATE/DELETE, compatível com o modo Sandbox.
--
-- Importante: o filtro de validade roda ANTES do dedup. Se rodasse depois,
-- um par de duplicatas exatas com o mesmo order_timestamp (empate no
-- ROW_NUMBER) poderia ter a cópia inválida "vencendo" o desempate e
-- derrubando o grupo inteiro de forma não-determinística entre execuções.
-- Filtrando antes, só sobram no dedup linhas já válidas e de fato
-- idênticas, então o desempate nunca muda o resultado.
CREATE OR REPLACE TABLE `{dataset_id}.stg_sales_clean` AS
WITH valid_rows AS (
  SELECT *
  FROM `{dataset_id}.raw_sales_orders`
  WHERE customer_id IS NOT NULL
    AND quantity > 0
    AND unit_price > 0
),
deduped AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY order_id, product_id
      ORDER BY order_timestamp
    ) AS row_num
  FROM valid_rows
)
SELECT
  order_id,
  order_timestamp,
  customer_id,
  customer_state,
  product_id,
  product_name,
  category,
  quantity,
  unit_price,
  discount_pct,
  ROUND(quantity * unit_price * (1 - discount_pct / 100), 2) AS net_revenue,
  payment_method,
  ingestion_date
FROM deduped
WHERE row_num = 1;
