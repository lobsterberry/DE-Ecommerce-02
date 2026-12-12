from pyspark.sql import functions as F
from spark_session import create_spark_session 
from table_specs import TABLE_SPECS
import os

spark = create_spark_session()

BUCKET_NAME = os.getenv("MINIO_BUCKET_NAME", "").strip()

# 1. สร้าง Database/Namespace ชื่อ bronze (ทำครั้งเดียว)
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")

def df_bronze(table_name: str):
    # 2. อ่านไฟล์ Parquet จาก Landing
    landing_path = f"s3a://{BUCKET_NAME}/landing/postgres/{table_name}/"
    df = spark.read.parquet(landing_path)

    # 3. เติมคอลัมน์บอกว่าโหลดเข้า Bronze เมื่อไหร่ (Best Practice ของชั้น Bronze)
    df_bronze = df.withColumn("_bronze_loaded_at", F.current_timestamp())

    return df_bronze

# 4. เขียนลง Iceberg Table
# table_name = "lakehouse.bronze.orders"

# if not spark.catalog.tableExists(table_name):
#     # ถ้ารันครั้งแรก ยังไม่มีตาราง -> สร้างใหม่เลย
#     df_bronze.writeTo(table_name).using("iceberg").create()
# else:
#     # ถ้ามีตารางแล้ว -> เพิ่มข้อมูลต่อท้าย (Append)
#     df_bronze.writeTo(table_name).append()


for spec in TABLE_SPECS:
    source_name = spec["name"]
    table_name = f"lakehouse.bronze.{source_name}"
    mode = spec["mode"]
    bronze_df = df_bronze(source_name)
    if mode == "incremental":
        if not spark.catalog.tableExists(table_name):
            # ถ้ารันครั้งแรก ยังไม่มีตาราง -> สร้างใหม่เลย
            bronze_df.writeTo(table_name).using("iceberg").create()
        else:
            # ถ้ามีตารางแล้ว -> เพิ่มข้อมูลต่อท้าย (Append)
            bronze_df.writeTo(table_name).append()

    elif mode == "full_snapshot":
        bronze_df.writeTo(table_name).using("iceberg").createOrReplace()



print("โหลดเข้า Bronze สำเร็จ!")
spark.stop()
