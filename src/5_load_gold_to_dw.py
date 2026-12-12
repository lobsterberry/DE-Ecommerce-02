"""Load Gold Iceberg tables into PostgreSQL Data Warehouse (ecommerce02_gold)."""

import os
from pyspark.sql import DataFrame, SparkSession, functions as F
from spark_session import create_spark_session

DW_HOST = os.getenv("POSTGRES_DW_INTERNAL_URL", "").strip() or os.getenv("POSTGRES_DW_URL", "").strip()
DW_DB = os.getenv("POSTGRES_DW_DB", "ecommerce02_gold").strip()
DW_USER = os.getenv("POSTGRES_DW_USER", "").strip()
DW_PASSWORD = os.getenv("POSTGRES_DW_PASSWORD", "").strip()

JDBC_URL = f"jdbc:postgresql://{DW_HOST}/{DW_DB}?reWriteBatchedInserts=true"


def get_max_id_from_dw(spark: SparkSession, table_name: str, id_col: str) -> int:
    """Fetch the latest ID from PostgreSQL DW; return 0 if table is empty or missing."""
    query = f"(SELECT COALESCE(MAX({id_col}), 0) AS max_id FROM {table_name}) AS sub"
    try:
        df_max = (
            spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", query)
            .option("user", DW_USER)
            .option("password", DW_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .load()
        )
        return int(df_max.collect()[0]["max_id"])
    except Exception:
        print(f"ไม่พบตาราง {table_name} ใน DW หรือยังไม่มีข้อมูล -> เริ่มโหลดตั้งแต่ ID = 0")
        return 0


def write_to_postgres(df: DataFrame, target_table: str, mode: str, num_partitions: int = 4) -> None:
    """Write a Spark DataFrame to PostgreSQL using batched JDBC inserts."""
    writer = (
        df.coalesce(num_partitions)
        .write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", target_table)
        .option("user", DW_USER)
        .option("password", DW_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "10000")
        .mode(mode)
    )
    if mode == "overwrite":
        writer = writer.option("truncate", "true")

    writer.save()


def main() -> None:
    """Load Gold Dimension/Mart (overwrite) and Fact (incremental append) to Postgres DW."""
    spark = create_spark_session()

    # 1. Dimension & Mart tables -> Overwrite (truncate keeps table schema & indexes)
    full_refresh_tables = [
        ("lakehouse.gold.dim_customers", "dim_customers"),
        ("lakehouse.gold.dim_products", "dim_products"),
        ("lakehouse.gold.mart_daily_sales", "mart_daily_sales"),
    ]
    for gold_table, dw_table in full_refresh_tables:
        df = spark.read.table(gold_table)
        write_to_postgres(df, dw_table, mode="overwrite")
        print(f"โหลด {dw_table} (overwrite) สำเร็จ")

    # 2. Fact table -> Incremental Load by order_item_id
    max_id = get_max_id_from_dw(spark, "fact_sales", "order_item_id")
    df_new_sales = (
        spark.read.table("lakehouse.gold.fact_sales")
        .filter(F.col("order_item_id") > max_id)
        .cache()
    )

    new_count = df_new_sales.count()
    if new_count > 0:
        write_to_postgres(df_new_sales, "fact_sales", mode="append")
        print(f"โหลด fact_sales เพิ่มใหม่ {new_count} แถว (order_item_id > {max_id}) สำเร็จ")
    else:
        print("fact_sales ไม่มีข้อมูลใหม่")

    df_new_sales.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
