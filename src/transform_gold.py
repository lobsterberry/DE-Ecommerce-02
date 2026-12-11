"""Load and transform Silver Iceberg tables into Gold Star Schema tables."""

from pyspark.sql import functions as F
from spark_session import create_spark_session


def main() -> None:
    """Build Gold dimension, fact, and mart tables from Silver Iceberg tables."""
    spark = create_spark_session()

    # 1. สร้าง Namespace ของชั้น Gold
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    # 2. อ่านข้อมูลจากชั้น Silver
    df_customers = spark.read.table("lakehouse.silver.customers")
    df_products = spark.read.table("lakehouse.silver.products")
    df_orders = spark.read.table("lakehouse.silver.orders")
    df_order_items = spark.read.table("lakehouse.silver.order_items")

    # 3. สร้าง Dimension Tables
    dim_customers = (
        df_customers
        .select("customer_id", "display_name", "email", "created_at")
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    dim_customers.writeTo("lakehouse.gold.dim_customers").using("iceberg").createOrReplace()

    dim_products = (
        df_products
        .select(
            "product_id",
            F.col("name").alias("product_name"),
            F.col("unit_price").alias("current_unit_price"),
            "created_at",
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    dim_products.writeTo("lakehouse.gold.dim_products").using("iceberg").createOrReplace()

    # 4. สร้าง Fact Table (Join order_items + orders)
    fact_sales = (
        df_order_items.alias("oi")
        .join(df_orders.alias("o"), on="order_id", how="inner")
        .select(
            F.col("oi.order_item_id"),
            F.col("oi.order_id"),
            F.col("o.customer_id"),
            F.col("oi.product_id"),
            F.col("o.status").alias("order_status"),
            F.col("oi.quantity"),
            F.col("oi.unit_price"),
            (F.col("oi.quantity") * F.col("oi.unit_price")).alias("line_total"),
            F.to_date("o.created_at").alias("order_date"),
            F.col("o.created_at").alias("ordered_at"),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )
    fact_sales.writeTo("lakehouse.gold.fact_sales").using("iceberg").createOrReplace()

    # 5. สร้างตารางสรุปยอดขายรายวันสำหรับ Dashboard
    mart_daily_sales = (
        fact_sales
        .groupBy("order_date", "order_status")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_items_sold"),
            F.sum("line_total").alias("total_revenue"),
        )
        .orderBy("order_date")
    )
    mart_daily_sales.writeTo("lakehouse.gold.mart_daily_sales").using("iceberg").createOrReplace()

    # 6. สรุปจำนวนแถวของแต่ละตารางในชั้น Gold
    gold_tables = [
        "lakehouse.gold.dim_customers",
        "lakehouse.gold.dim_products",
        "lakehouse.gold.fact_sales",
        "lakehouse.gold.mart_daily_sales",
    ]
    for table_name in gold_tables:
        row_count = spark.read.table(table_name).count()
        print(f"{table_name}: {row_count} rows")

    print("โหลดข้อมูลเข้าชั้น Gold สำเร็จ!")
    spark.stop()


if __name__ == "__main__":
    main()
