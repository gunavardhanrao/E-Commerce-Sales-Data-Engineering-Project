from pyspark import pipelines as dp
from pyspark.sql.functions import col

@dp.materialized_view(
    name="gold_delivered_orders",
    comment="Validated delivered e-commerce orders prepared for Gold analytics"
)
def gold_delivered_orders():
    return (
        spark.read.table("ecommerce_sdp.default.silver_orders")
        .filter(col("order_status") == "Delivered")
    )