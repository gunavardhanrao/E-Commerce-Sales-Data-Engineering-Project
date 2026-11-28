from pyspark import pipelines as dp
from pyspark.sql.functions import col, countDistinct, sum, round, when

@dp.materialized_view(
    name="gold_sales_summary",
    comment="Executive KPIs across all valid and delivered e-commerce orders"
)
def gold_sales_summary():
    silver_df = spark.read.table("ecommerce_sdp.default.silver_orders")

    return (
        silver_df
        .agg(
            countDistinct("order_id").alias("total_valid_orders"),
            countDistinct(when(col("order_status") == "Delivered", col("order_id"))).alias("delivered_orders"),
            countDistinct(when(col("order_status") == "Shipped", col("order_id"))).alias("shipped_orders"),
            countDistinct(when(col("order_status") == "Processing", col("order_id"))).alias("processing_orders"),
            countDistinct(when(col("order_status") == "Cancelled", col("order_id"))).alias("cancelled_orders"),
            countDistinct(when(col("order_status") == "Returned", col("order_id"))).alias("returned_orders"),
            round(sum(when(col("order_status") == "Delivered", col("order_amount")).otherwise(0)), 2).alias("total_delivered_revenue"),
            sum(when(col("order_status") == "Delivered", col("quantity")).otherwise(0)).alias("delivered_units_sold")
        )
        .withColumn("average_order_value", round(col("total_delivered_revenue") / col("delivered_orders"), 2))
        .withColumn("delivery_rate_pct", round((col("delivered_orders") / col("total_valid_orders")) * 100, 2))
        .withColumn("cancellation_rate_pct", round((col("cancelled_orders") / col("total_valid_orders")) * 100, 2))
    )