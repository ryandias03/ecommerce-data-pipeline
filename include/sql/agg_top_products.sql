-- Ranking de produtos por dia: quantidade vendida e receita gerada.
CREATE OR REPLACE TABLE `{dataset_id}.agg_top_products` AS
WITH product_daily AS (
  SELECT
    DATE(order_timestamp) AS order_date,
    product_id,
    product_name,
    category,
    SUM(quantity) AS units_sold,
    SUM(net_revenue) AS total_revenue
  FROM `{dataset_id}.stg_sales_clean`
  GROUP BY order_date, product_id, product_name, category
)
SELECT
  *,
  RANK() OVER (
    PARTITION BY order_date
    ORDER BY total_revenue DESC
  ) AS revenue_rank
FROM product_daily
ORDER BY order_date, revenue_rank;
