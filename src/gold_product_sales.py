from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, countDistinct, round, dense_rank
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_product_sales",
    comment="Product-wise delivered sales and product performance"
)
def gold_product_sales():
    delivered_df = spark.read.table("ecommerce_sdp.default.gold_delivered_orders")

    product_sales_df = (
        delivered_df
        .groupBy("product_name", "category")
        .agg(
            countDistinct("order_id").alias("total_delivered_orders"),
            sum("quantity").alias("total_units_sold"),
            round(sum("order_amount"), 2).alias("total_revenue"),
            round(sum("order_amount") / sum("quantity"), 2).alias("average_selling_price")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())
    return product_sales_df.withColumn("revenue_rank", dense_rank().over(ranking_window))