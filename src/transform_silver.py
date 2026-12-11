from pyspark.sql import functions as F
from pyspark.sql.window import Window
from spark_session import create_spark_session
from table_specs import TABLE_SPECS

spark = create_spark_session()

# สร้าง Namespace ของชั้น Silver (ทำครั้งเดียวเหมือน Bronze)
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")



for spec in TABLE_SPECS:
    source_name = spec["name"]
    table_name = f"lakehouse.bronze.{source_name}"
    silver_table = f"lakehouse.silver.{source_name}"  # 4. เขียนลง Iceberg ชั้น Silver
    primary_keys = spec["primary_keys"]
    mode = spec["mode"]
    # อ่านข้อมูลจาก Iceberg ชั้น Bronze
    df_bronze = spark.read.table(table_name)
    # จัดรูปแบบข้อความตามคอลัมน์ที่ระบุใน TABLE_SPECS
    for column_name in spec["upper_and_trim"] or ():
        df_bronze = df_bronze.withColumn(
            column_name, F.upper(F.trim(F.col(column_name)))
        )

    if mode == "incremental":
        watermark = F.col(spec["watermark_col"])
        latest_first = [watermark.desc_nulls_last()]
        if "extract_date" in df_bronze.columns:
            latest_first.append(F.when(watermark.isNull(), F.col("extract_date")).desc())
        latest_first.append(F.col("_bronze_loaded_at").desc())
        w = Window.partitionBy(*primary_keys).orderBy(*latest_first)

        df_silver = (
            df_bronze
            .dropna(subset=list(primary_keys))                    # กรองแถวที่มีคีย์หลักไม่ครบ
            .withColumn("_rn", F.row_number().over(w))             # ใส่เลขลำดับ 1, 2, 3...
            .filter(F.col("_rn") == 1)                             # เลือกเฉพาะแถวล่าสุด
            .drop("_rn", "_bronze_loaded_at")                      # ลบคอลัมน์ชั่วคราวออก
            .withColumn("_silver_updated_at", F.current_timestamp())
        )
    
        if not spark.catalog.tableExists(silver_table):
            # รันครั้งแรก: ยังไม่มีตาราง -> สร้างใหม่เลย
            df_silver.writeTo(silver_table).using("iceberg").create()
        else:
            # รันครั้งถัดไป: มีตารางแล้ว -> ใช้ MERGE INTO เพื่ออัปเดต/เพิ่มข้อมูล
            df_silver.createOrReplaceTempView(f"staging_{source_name}")
            merge_condition = " AND ".join(
                f"target.{key} = source.{key}" for key in primary_keys
            )

            spark.sql(f"""
                MERGE INTO {silver_table} AS target
                USING staging_{source_name} AS source
                ON {merge_condition}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)

    elif mode == "full_snapshot":
        df_products = (
        df_bronze
        .drop("_bronze_loaded_at")
        .withColumn("_silver_updated_at", F.current_timestamp())
        )
        df_products.writeTo(f"lakehouse.silver.{source_name}").using("iceberg").createOrReplace()

#End For Loop

print("โหลดเข้า Silver สำเร็จ!")
spark.stop()
