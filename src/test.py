"""Preview Bronze orders and the Silver and Gold Iceberg tables."""

from spark_session import create_spark_session
from table_specs import TABLE_SPECS


TABLE_NAMES = (
    "lakehouse.bronze.orders",
    *(f"lakehouse.silver.{spec['name']}" for spec in TABLE_SPECS),
    "lakehouse.gold.dim_customers",
    "lakehouse.gold.dim_products",
    "lakehouse.gold.fact_sales",
    "lakehouse.gold.mart_daily_sales",
)


def main() -> None:
    spark = create_spark_session()
    try:
        for table_name in TABLE_NAMES:
            print(f"Sample rows from {table_name}")
            spark.read.table(table_name).show(5)

            print(f"Recent Iceberg snapshots for {table_name}")
            snapshots = spark.read.table(f"{table_name}.snapshots")
            snapshots.select("snapshot_id", "committed_at", "operation").orderBy(
                "committed_at", ascending=False
            ).show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
