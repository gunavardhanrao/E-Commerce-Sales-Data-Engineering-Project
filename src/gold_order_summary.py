from pyspark import pipelines as dp
from pyspark.sql.functions import col, countDistinct, sum, round

@dp.materialized_view(
    name="gold_order_summary",
    comment="Order lifecycle and status distribution across all valid Silver records"
)
def gold_order_summary():
    silver_df = spark.read.table("ecommerce_sdp.default.silver_orders")
    total_orders = silver_df.select(countDistinct("order_id")).collect()[0][0]

    return (
        silver_df
        .groupBy("order_status")
        .agg(
            countDistinct("order_id").alias("order_count"),
            sum("quantity").alias("total_units"),
            round(sum("order_amount"), 2).alias("gross_order_value")
        )
        .withColumn("order_share_pct", round((col("order_count") / total_orders) * 100, 2))
        .orderBy(col("order_count").desc())
    )