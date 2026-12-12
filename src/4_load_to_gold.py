"""Load and transform Silver Iceberg tables into Gold Star Schema tables."""

from pyspark.sql import DataFrame, functions as F
from spark_session import create_spark_session


def build_fact_sales(df_order_items: DataFrame, df_orders: DataFrame) -> DataFrame:
    """Join order_items และ orders โดยเลือกเฉพาะคอลัมน์ที่จำเป็นก่อน Join เพื่อลดขนาด Shuffle."""
    oi_projected = df_order_items.select(
        "order_item_id", "order_id", "product_id", "quantity", "unit_price"
    )
    o_projected = df_orders.select(
        "order_id", "customer_id", "status", "created_at"
    )

    return (
        oi_projected.alias("oi")
        .join(o_projected.alias("o"), on="order_id", how="inner")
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


def build_mart_daily_sales(df_fact: DataFrame) -> DataFrame:
    """สรุปยอดขายรายวันจากตาราง Gold fact_sales."""
    return (
        df_fact
        .groupBy("order_date", "order_status")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_items_sold"),
            F.sum("line_total").alias("total_revenue"),
        )
    )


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

    # 4. สร้าง Fact Table แบบ Incremental (Partitioned by order_date + MERGE INTO)
    # เพื่อหลีกเลี่ยงการ Join และเขียนทับข้อมูลหลายล้านแถวใหม่ทั้งหมดทุกครั้งที่รัน
    fact_table = "lakehouse.gold.fact_sales"
    df_affected_dates = None

    if not spark.catalog.tableExists(fact_table):
        # รันครั้งแรก: ยังไม่มีตาราง -> Join ทั้งก้อน แล้วแบ่ง Partition ตาม order_date และเรียงข้อมูลใน Partition
        fact_sales = build_fact_sales(df_order_items, df_orders)
        (
            fact_sales
            .repartition("order_date")
            .sortWithinPartitions("order_date", "order_id")
            .writeTo(fact_table)
            .using("iceberg")
            .partitionedBy("order_date")
            .create()
        )
    else:
        # รันครั้งถัดไป: หาจุดเวลาล่าสุดที่โหลดเข้า Gold เพื่อคัดเฉพาะ order_id ที่มีการเปลี่ยนแปลงใน Silver
        last_gold_updated_at = (
            spark.read.table(fact_table)
            .agg(F.max("_gold_updated_at"))
            .first()[0]
        )

        if last_gold_updated_at is not None:
            changed_orders = df_orders.filter(
                F.col("_silver_updated_at") > last_gold_updated_at
            ).select("order_id")
            changed_items = df_order_items.filter(
                F.col("_silver_updated_at") > last_gold_updated_at
            ).select("order_id")
            df_changed_order_ids = changed_orders.union(changed_items).distinct()
        else:
            df_changed_order_ids = df_orders.select("order_id").distinct()

        if df_changed_order_ids.limit(1).count() == 0:
            print("ไม่มีข้อมูล orders / order_items ใหม่หรืออัปเดตสำหรับ fact_sales")
        else:
            # กรองข้อมูลทั้ง 2 ตารางด้วย left_semi join ก่อนนำไป Join จริง เพื่อลดปริมาณข้อมูลที่ต้อง Shuffle
            oi_filtered = df_order_items.join(df_changed_order_ids, on="order_id", how="left_semi")
            o_filtered = df_orders.join(df_changed_order_ids, on="order_id", how="left_semi")

            fact_incremental = build_fact_sales(oi_filtered, o_filtered)
            fact_incremental.createOrReplaceTempView("staging_fact_sales")

            # เก็บรายการ order_date ที่ได้รับผลกระทบไว้สำหรับอัปเดต mart_daily_sales เฉพาะวันที่เปลี่ยน
            df_affected_dates = fact_incremental.select("order_date").distinct()

            # ใช้ MERGE INTO อัปเดตเฉพาะแถวที่เปลี่ยน (เช่น status เปลี่ยน) และเพิ่มแถวใหม่
            spark.sql(f"""
                MERGE INTO {fact_table} AS target
                USING staging_fact_sales AS source
                ON target.order_item_id = source.order_item_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)

    # 5. สร้างตารางสรุปยอดขายรายวันสำหรับ Dashboard
    # อ่านจากตาราง Gold fact_sales ที่เขียนเสร็จแล้วโดยตรง (ไม่ใช้ตัวแปร Lazy DataFrame เดิม)
    # เพื่อป้องกันไม่ให้ Spark กลับไปคำนวณและ Join ตาราง Silver ซ้ำอีกรอบ
    mart_table = "lakehouse.gold.mart_daily_sales"
    df_fact_gold = spark.read.table(fact_table)

    if not spark.catalog.tableExists(mart_table):
        # รันครั้งแรก: สร้างตารางแบบแบ่ง Partition ตาม order_date เพื่อให้ overwritePartitions() ทำงานได้
        mart_daily_sales = build_mart_daily_sales(df_fact_gold).sortWithinPartitions("order_status")
        (
            mart_daily_sales
            .writeTo(mart_table)
            .using("iceberg")
            .partitionedBy("order_date")
            .create()
        )
    elif df_affected_dates is not None:
        # รันครั้งถัดไป: คำนวณใหม่เฉพาะ order_date ที่เปลี่ยนแปลง แล้วเขียนทับเฉพาะ Partition ของวันนั้นๆ
        df_fact_affected = df_fact_gold.join(df_affected_dates, on="order_date", how="left_semi")
        mart_incremental = build_mart_daily_sales(df_fact_affected).sortWithinPartitions("order_status")
        mart_incremental.writeTo(mart_table).overwritePartitions()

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
