from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, countDistinct, round, dense_rank
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_category_sales",
    comment="Category-wise delivered sales and product performance"
)
def gold_category_sales():
    delivered_df = spark.read.table("ecommerce_sdp.default.gold_delivered_orders")

    category_sales_df = (
        delivered_df
        .groupBy("category")
        .agg(
            countDistinct("order_id").alias("total_delivered_orders"),
            sum("quantity").alias("total_units_sold"),
            round(sum("order_amount"), 2).alias("total_revenue"),
            round(sum("order_amount") / countDistinct("order_id"), 2).alias("average_order_value")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())
    return category_sales_df.withColumn("revenue_rank", dense_rank().over(ranking_window))