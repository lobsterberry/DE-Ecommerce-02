"""SparkSession builder configured for PostgreSQL JDBC and MinIO S3A."""

from pyspark.sql import SparkSession
import os


def create_spark_session() -> SparkSession:
    """Create a SparkSession tuned for Parquet landing writes on MinIO S3A."""

    timezone: str = "Asia/Bangkok"
    access_key= os.getenv("MINIO_ROOT_USER", "").strip() #strip() = trim
    secret_key=os.getenv("MINIO_ROOT_PASSWORD", "").strip()
    minio_endpoint = os.getenv("MINIO_INTERNAL_ENDPOINT", "").strip() or os.getenv("MINIO_ROOT_URL", "").strip()
    bucket_name = os.getenv("MINIO_BUCKET_NAME", "").strip()
    ssl_enabled = minio_endpoint.lower().startswith("https://")

# 1. สร้าง SparkSession พร้อม Driver ของ PostgreSQL และ S3 (Hadoop AWS)
    builder = (
        SparkSession.builder.appName("PostgresToS3Incremental")
        # Timezone & Parquet type fidelity
        .config("spark.sql.session.timeZone", timezone)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # --- Adaptive Query Execution (AQE) & Shuffle Tuning ---
        # เปิดใช้งาน AQE เพื่อปรับแผนการ Join (เช่น เปลี่ยนเป็น Broadcast Join อัตโนมัติ) และรวม Partition เล็กๆ หลัง Shuffle
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        # ลดจำนวน Shuffle Partition จากค่าเริ่มต้น 200 เหลือ 32 (หรือปรับผ่าน env) เพื่อลด overhead บนเครื่องเดียว
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "32"))
        # เปิดใช้งาน Iceberg ---
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # Avoid OpenJDK 17 C1 JIT SIGSEGV in Iceberg vectorized Arrow Parquet reader
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        # ตั้งชื่อ Catalog ว่า "lakehouse" (ตั้งชื่ออะไรก็ได้)
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", f"s3a://{bucket_name}/warehouse")
        # MinIO S3A filesystem configuration
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "true" if ssl_enabled else "false",
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.buffer.dir", "/tmp/s3a")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
