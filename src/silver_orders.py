from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, array, array_compact, lit, concat_ws

VALID_STATUSES = ["Delivered", "Shipped", "Processing", "Cancelled", "Returned"]

def evaluate_rules(df):
    r1 = when(col("order_id").isNull(), lit("R1: Missing order_id"))
    r2 = when(col("order_date").isNull(), lit("R2: Invalid or missing order_date"))
    r3 = when(col("quantity").isNull() | (col("quantity") <= 0), lit("R3: Quantity must be > 0"))
    r4 = when(col("unit_price").isNull() | (col("unit_price") <= 0), lit("R4: Unit price must be > 0"))
    r5 = when(
        col("customer_id").isNull() |
        col("product_name").isNull() |
        col("category").isNull() |
        col("city").isNull() |
        col("payment_mode").isNull(),
        lit("R5: Missing required dimension field")
    )
    r6 = when(
        col("order_status").isNull() | (~col("order_status").isin(VALID_STATUSES)),
        lit("R6: Invalid order_status")
    )

    reasons = array_compact(array(r1, r2, r3, r4, r5, r6))
    return (
        df
        .withColumn("rejection_reasons", concat_ws("; ", reasons))
        .withColumn("is_valid", col("rejection_reasons") == "")
    )

@dp.materialized_view(
    name="silver_orders",
    comment="Validated and deduplicated e-commerce order records"
)
def silver_orders():
    df = (
        spark.read.table("ecommerce_sdp.default.silver_orders_typed")
        .dropDuplicates(["order_id"])
    )
    evaluated_df = evaluate_rules(df)
    return evaluated_df.filter(col("is_valid")).drop("rejection_reasons", "is_valid")

@dp.materialized_view(
    name="silver_orders_rejected",
    comment="Rejected e-commerce order records with validation failure reasons"
)
def silver_orders_rejected():
    df = (
        spark.read.table("ecommerce_sdp.default.silver_orders_typed")
        .dropDuplicates(["order_id"])
    )
    evaluated_df = evaluate_rules(df)
    return evaluated_df.filter(~col("is_valid")).drop("is_valid")