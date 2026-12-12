from pyspark.sql import functions as F
import os
from datetime import datetime 
from spark_session import create_spark_session
from table_specs import TABLE_SPECS



# --- ตั้งค่าการเชื่อมต่อและ Path ---
POSTGRES_ENDPOINT = os.getenv("POSTGRES_INTERNAL_URL", "").strip() or os.getenv("POSTGRES_URL", "").strip()
DATABASE_NAME = os.getenv("POSTGRES_DB", "").strip()
JDBC_URL = f"jdbc:postgresql://{POSTGRES_ENDPOINT}/{DATABASE_NAME}"
DB_USER = os.getenv("POSTGRES_USER", "").strip()
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "").strip()
BUCKET_NAME = os.getenv("MINIO_BUCKET_NAME", "").strip()
RUN_DATE = datetime.now().strftime("%Y-%m-%d")

spark = create_spark_session()

# 2. ดึงค่า Watermark ล่าสุดจาก S3 (ถ้ายังไม่เคยรันมาก่อน จะใช้ค่า Default)
def get_watermark(path: str, initial_value: str) -> str:
    try:
        return spark.read.parquet(path).collect()[0]["max_wm"]
    except Exception:
        return initial_value


def save_watermark(path: str, max_wm_value: str):
    wm_df = spark.createDataFrame([(str(max_wm_value),)], ["max_wm"])
    wm_df.write.mode("overwrite").parquet(path)


def read_postgres(query: str):
    return spark.read \
        .format("jdbc") \
        .option("url", JDBC_URL) \
        .option("dbtable", query) \
        .option("user", DB_USER) \
        .option("password", DB_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .load()


# --- เริ่ม Loop ทีละตาราง ---
for spec in TABLE_SPECS:
    table_name = spec["name"]
    source_table = spec["source_table"]
    mode = spec["mode"]
    wm_col = spec.get("watermark_col")
    cols_str = ", ".join(spec["columns"])

    s3_landing_path = f"s3a://{BUCKET_NAME}/landing/postgres/{table_name}/"

    print(f"\n--- Processing: {table_name} ({mode}) ---")

    # 1. สร้าง SQL Query ตาม Strategy ของแต่ละตาราง
    if mode == "full_snapshot":
        query = f"(SELECT {cols_str} FROM {source_table}) AS sub"

    elif mode == "incremental":
        watermark_key = spec.get("watermark_key", table_name)
        s3_watermark_path = f"s3a://{BUCKET_NAME}/landing/postgres/_metadata/watermark_{watermark_key}/"
        initial_value = spec.get("watermark_initial_value", "1970-01-01 00:00:00+07:00")
        last_wm = get_watermark(s3_watermark_path, initial_value)
        print(f"Last watermark ({wm_col}): {last_wm}")
        query = f"""
            (SELECT {cols_str}
             FROM {source_table}
             WHERE {wm_col} > '{last_wm}') AS sub
        """

    # 2. โหลดข้อมูลจาก PostgreSQL
    df = read_postgres(query)

    if df.isEmpty():
        print(f"No data to load for {table_name}.")
        continue

    # 3. เตรียม DataFrame และเขียนลง S3
    if mode == "full_snapshot":
        # Full snapshot เขียนทับข้อมูลทั้งหมด หรือจะเขียนแยก partition วันที่ก็ได้
        df_to_write = df.withColumn("extract_date", F.lit(RUN_DATE))
        df_to_write.write \
            .mode("overwrite") \
            .parquet(s3_landing_path)
        print(f"Overwrote full snapshot for {table_name}.")

    elif mode == "incremental":
        new_wm = df.agg(F.max(wm_col).cast("string")).collect()[0][0]
        df_to_write = df.withColumn("extract_date", F.lit(RUN_DATE))

        df_to_write.write \
            .mode("append") \
            .partitionBy("extract_date") \
            .parquet(s3_landing_path)

        save_watermark(s3_watermark_path, new_wm)
        print(f"Appended {table_name} and updated watermark to: {new_wm}")

spark.stop()

