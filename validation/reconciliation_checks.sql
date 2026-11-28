-- 1. Layer-by-Layer Row Count Audit
SELECT '01_bronze_orders_sdp' AS layer_table, COUNT(*) AS row_count FROM ecommerce_sdp.default.bronze_orders_sdp
UNION ALL
SELECT '02_silver_orders_cleaned', COUNT(*) FROM ecommerce_sdp.default.silver_orders_cleaned
UNION ALL
SELECT '03_silver_orders_typed', COUNT(*) FROM ecommerce_sdp.default.silver_orders_typed
UNION ALL
SELECT '04_silver_orders (valid)', COUNT(*) FROM ecommerce_sdp.default.silver_orders
UNION ALL
SELECT '05_silver_orders_rejected', COUNT(*) FROM ecommerce_sdp.default.silver_orders_rejected
UNION ALL
SELECT '06_gold_delivered_orders', COUNT(*) FROM ecommerce_sdp.default.gold_delivered_orders;

-- 2. Rejection Reason Breakdown
SELECT rejection_reasons, COUNT(*) AS rejected_count
FROM ecommerce_sdp.default.silver_orders_rejected
GROUP BY rejection_reasons
ORDER BY rejected_count DESC;

-- 3. Cross-Table Gold Revenue Reconciliation (Must equal 5,788,726.91)
SELECT 'gold_delivered_orders' AS source, ROUND(SUM(order_amount), 2) AS total_revenue FROM ecommerce_sdp.default.gold_delivered_orders
UNION ALL
SELECT 'gold_city_sales', ROUND(SUM(total_revenue), 2) FROM ecommerce_sdp.default.gold_city_sales
UNION ALL
SELECT 'gold_category_sales', ROUND(SUM(total_revenue), 2) FROM ecommerce_sdp.default.gold_category_sales
UNION ALL
SELECT 'gold_product_sales', ROUND(SUM(total_revenue), 2) FROM ecommerce_sdp.default.gold_product_sales
UNION ALL
SELECT 'gold_payment_analysis', ROUND(SUM(total_revenue), 2) FROM ecommerce_sdp.default.gold_payment_analysis
UNION ALL
SELECT 'gold_sales_summary', total_delivered_revenue FROM ecommerce_sdp.default.gold_sales_summary;
