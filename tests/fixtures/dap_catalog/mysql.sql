-- Disposable instance only; run after creating login 'demo_catalog'@'%'.
CREATE DATABASE demo_retail CHARACTER SET utf8mb4;
CREATE DATABASE demo_private;
CREATE TABLE demo_private.demo_hidden (id int);
CREATE TABLE demo_retail.demo_my_refunds (
  refund_id bigint unsigned NOT NULL,
  order_id bigint unsigned NOT NULL,
  refund_amount decimal(12,2) NOT NULL COMMENT '商品退款未税金额，不含运费',
  reason varchar(80) COMMENT '退款原因代码',
  PRIMARY KEY (refund_id, order_id)
) COMMENT '零售退款记录（MySQL）';
CREATE TABLE demo_retail.demo_my_channels (
  code varchar(16) NOT NULL UNIQUE COMMENT '渠道代码',
  title varchar(80) NULL
) COMMENT '销售渠道维表（MySQL）';
-- Escape '_' under MySQL default partial_revokes=OFF, so the grant is exact.
GRANT REFERENCES ON `demo\_retail`.* TO 'demo_catalog'@'%';
GRANT REFERENCES (refund_id) ON demo_retail.demo_my_refunds TO 'demo_partial'@'%';
