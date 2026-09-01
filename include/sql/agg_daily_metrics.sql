-- Métricas diárias: receita total, ticket médio e nº de pedidos por dia.
CREATE OR REPLACE TABLE `{dataset_id}.agg_daily_metrics` AS
SELECT
  DATE(order_timestamp) AS order_date,
  COUNT(DISTINCT order_id) AS total_orders,
  SUM(net_revenue) AS total_revenue,
  ROUND(SUM(net_revenue) / COUNT(DISTINCT order_id), 2) AS avg_ticket
FROM `{dataset_id}.stg_sales_clean`
GROUP BY order_date
ORDER BY order_date;
