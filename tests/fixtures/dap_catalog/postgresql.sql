-- Disposable demo_retail database only; run after creating login demo_catalog.
CREATE SCHEMA demo_sales;
CREATE SCHEMA demo_private;
CREATE TABLE demo_private.demo_hidden (id integer);
CREATE TABLE demo_sales.demo_pg_orders (
  order_id bigint NOT NULL,
  order_day date NOT NULL,
  net_amount numeric(12,2) NOT NULL,
  currency varchar(3),
  tags text[],
  PRIMARY KEY (order_id, order_day) INCLUDE (currency)
) PARTITION BY RANGE (order_day);
COMMENT ON TABLE demo_sales.demo_pg_orders IS '零售净额订单（PostgreSQL）';
COMMENT ON COLUMN demo_sales.demo_pg_orders.net_amount IS '折扣后未税金额，不含运费';
COMMENT ON COLUMN demo_sales.demo_pg_orders.currency IS 'ISO 4217 币种代码';
CREATE VIEW demo_sales.demo_pg_daily AS SELECT order_day, net_amount FROM demo_sales.demo_pg_orders;
GRANT USAGE ON SCHEMA demo_sales TO demo_catalog;
