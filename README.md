# de-ecommerce-02 — Data Lakehouse Pipeline (PostgreSQL → Landing → Bronze → Silver → Gold)

โปรเจกต์ฝึกทำ Data Engineering สถาปัตยกรรม **Data Lakehouse (Medallion Architecture)** สำหรับระบบ E-commerce จำลอง โดยใช้ **Apache Spark 3.5.5 (PySpark)** บน Docker เพื่อดึงข้อมูลจาก **PostgreSQL** (`ecommerce_seed`) ไปยัง **MinIO** Object Storage (`s3a://de-ecommerce-02/`) ในชั้น **Landing Zone (Parquet)** และจัดการข้อมูลผ่านชั้น **Bronze**, **Silver** และ **Gold** ด้วย **Apache Iceberg 1.6.1**

---

## สถาปัตยกรรมและขั้นตอนการทำงาน

```text
PostgreSQL (ecommerce_seed)
   │  JDBC (Full Snapshot / Incremental Watermark)
   ▼
MinIO Landing Zone (s3a://<bucket>/landing/postgres/<table>/)
   │  Parquet (Snappy, TIMESTAMP_MICROS) + Watermark metadata
   ▼
Apache Iceberg Bronze Layer (lakehouse.bronze.<table>)
   │  Raw append / full snapshot @ s3a://<bucket>/warehouse
   ▼
Apache Iceberg Silver Layer (lakehouse.silver.<table>)
   │  Deduplicate (Window) + Clean + MERGE INTO / createOrReplace
   ▼
Apache Iceberg Gold Layer (lakehouse.gold.<dim/fact/mart>)
   │  Star Schema (dim_customers, dim_products, fact_sales, mart_daily_sales)
```

- แผนภาพอ้างอิงในโปรเจกต์: [ELT.png](ELT.png), [merge_vs_append.png](merge_vs_append.png)
- โครงสร้างฐานข้อมูลต้นทาง (ER Diagram): [er-diagram.md](er-diagram.md)

---

## โครงสร้างโปรเจกต์

- [docker/spark/Dockerfile](docker/spark/Dockerfile) — Image `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu` พร้อมฝัง JAR ที่จำเป็น:
  - `postgresql-42.7.5.jar`
  - `hadoop-aws-3.3.4.jar`
  - `aws-java-sdk-bundle-1.12.262.jar`
  - `iceberg-spark-runtime-3.5_2.12-1.6.1.jar`
- [docker-compose.yml](docker-compose.yml) — กำหนด Service `spark-extract`, `spark-bronze`, `spark-silver`, `spark-gold` และ `spark-verify` เชื่อมต่อกับ External Docker Networks (`mock-data-ecommerce_default` และ `minio_default`)
- [src/spark_session.py](src/spark_session.py) — สร้าง `SparkSession` พร้อมตั้งค่า Timezone `Asia/Bangkok`, Parquet (`snappy`, `TIMESTAMP_MICROS`), MinIO S3A และ Iceberg Hadoop Catalog ชื่อ `lakehouse` (`s3a://<bucket>/warehouse`)
- [src/table_specs.py](src/table_specs.py) — นิยามตารางธุรกิจทั้ง 5 ตาราง, Primary Keys, Columns และกลยุทธ์การดึงข้อมูล (`TABLE_SPECS`)
- [src/1_extract_to_landing.py](src/1_extract_to_landing.py) — Pipeline ชั้น **Extract** ดึงข้อมูลจาก PostgreSQL ลง MinIO Landing Zone พร้อมจัดการ Watermark
- [src/2_load_to_bronze.py](src/2_load_to_bronze.py) — Pipeline ชั้น **Bronze** อ่านไฟล์ Parquet จาก Landing Zone เติมคอลัมน์ `_bronze_loaded_at` และเขียนลงตาราง Iceberg `lakehouse.bronze.*`
- [src/3_load_to_silver.py](src/3_load_to_silver.py) — Pipeline ชั้น **Silver** ทำความสะอาดข้อความ, ตัดแถวซ้ำด้วย Window Function และอัปเดตลง `lakehouse.silver.*` ด้วย `MERGE INTO` / `createOrReplace()`
- [src/4_load_to_gold.py](src/4_load_to_gold.py) — Pipeline ชั้น **Gold** สร้างโมเดล Star Schema (`dim_customers`, `dim_products`, `fact_sales`) และตารางสรุป (`mart_daily_sales`) ลง `lakehouse.gold.*`
- [src/test.py](src/test.py) — สคริปต์สำหรับอ่านข้อมูลตัวอย่างและดูประวัติ Snapshot ของ `lakehouse.bronze.orders` และทุกตารางที่ Pipeline สร้างในชั้น Silver และ Gold
- [er-diagram.md](er-diagram.md) — แผนภาพ ER ของตารางธุรกิจใน PostgreSQL

---

## กลยุทธ์การดึงข้อมูลและการโหลดเข้า Bronze (`TABLE_SPECS`)

| ตาราง | ต้นทาง (`PostgreSQL`) | Primary Key | Extract Mode | Watermark | Bronze Write Mode |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `products` | `public.products` | `product_id` | `full_snapshot` | — | `createOrReplace()` |
| `customers` | `public.customers` | `customer_id` | `incremental` | `created_at` | `create()` / `append()` |
| `orders` | `public.orders` | `order_id` | `incremental` | `updated_at` | `create()` / `append()` |
| `order_items` | `public.order_items` | `order_id`, `product_id` | `incremental` | `order_item_id` | `create()` / `append()` |
| `payment_transactions` | `public.payment_transactions` | `transaction_id` | `incremental` | `attempted_at` | `create()` / `append()` |

> **หมายเหตุ:**
> - โหมด `incremental` เขียนข้อมูลแบบ `append` แบ่งพาร์ทิชันตาม `extract_date=YYYY-MM-DD` และเก็บ Watermark ไว้ใน `s3a://<bucket>/landing/postgres/_metadata/` โดย Watermark แบบ timestamp เริ่มที่ `1970-01-01 00:00:00+07:00`
> - `order_items` ใช้ `order_item_id` แบบ `bigint GENERATED ALWAYS AS IDENTITY` เป็น Watermark สำหรับรายการที่เพิ่มใหม่ โดยเริ่มที่ `0` และบันทึกค่าไว้ใน `watermark_order_items_order_item_id/` เมื่อรันครั้งแรก Extract จะอ่านรายการย้อนหลังจาก PostgreSQL หากใช้ข้อมูลจากการรันเดิม ให้เตรียม Parquet ใน Landing และตาราง Iceberg ใน Bronze และ Silver ให้มีคอลัมน์ `order_item_id` ชนิด `bigint` ก่อนโหลดข้อมูลเข้า Bronze
> - โหมด `full_snapshot` (`products`) จะเขียนทับไฟล์ Parquet ใน Landing (`overwrite`) และสร้างหรือแทนที่ตาราง Iceberg ใน Bronze (`createOrReplace()`)

---

## สิ่งที่ต้องเตรียมก่อนรัน (Prerequisites)

1. **Docker & Docker Compose**
2. **External Docker Networks** ที่ต้องมีอยู่ก่อน (รัน Container ของ PostgreSQL และ MinIO ไว้แล้ว):
   - `mock-data-ecommerce_default` (PostgreSQL)
   - `minio_default` (MinIO)
3. **ไฟล์ `.env`** สำหรับกำหนดค่าเชื่อมต่อ PostgreSQL และ MinIO:

```env
POSTGRES_URL=<postgres_host>
POSTGRES_DB=ecommerce_seed
POSTGRES_USER=<postgres_user>
POSTGRES_PASSWORD=<postgres_password>

MINIO_ROOT_URL=<minio_host:port>
MINIO_ROOT_USER=<minio_access_key>
MINIO_ROOT_PASSWORD=<minio_secret_key>
MINIO_BUCKET_NAME=de-ecommerce-02
```

---

## วิธีใช้งาน (Quick Start)

### 1. Build Spark Docker Image (ทำครั้งแรกหรือเมื่อแก้ไข Dockerfile)

```powershell
docker compose build spark-extract
```

### 2. รัน Extract Pipeline (PostgreSQL → MinIO Landing)

```powershell
docker compose run --rm spark-extract
```

### 3. รัน Bronze Load Pipeline (MinIO Landing → Iceberg Bronze)

```powershell
docker compose run --rm spark-bronze
```

### 4. รัน Silver Transform Pipeline (Iceberg Bronze → Iceberg Silver)

```powershell
docker compose run --rm spark-silver
```

### 5. รัน Gold Transform Pipeline (Iceberg Silver → Iceberg Gold)

```powershell
docker compose run --rm spark-gold
```

### 6. ทดสอบอ่านข้อมูลและดู Iceberg Snapshots

```powershell
docker compose run --rm --entrypoint /opt/spark/bin/spark-submit spark-bronze --master local[*] /app/src/test.py
```

*(หมายเหตุ: ใน [docker-compose.yml](docker-compose.yml) มี Service `spark-verify` ที่ชี้ไปยัง `/app/scripts/verify_landing.py` ซึ่งยังไม่มีไฟล์ดังกล่าวใน Repository ปัจจุบัน)*

---

## โครงสร้างข้อมูลใน MinIO (`de-ecommerce-02`)

```text
s3a://de-ecommerce-02/
├── landing/
│   └── postgres/
│       ├── products/part-*.snappy.parquet
│       ├── customers/extract_date=YYYY-MM-DD/part-*.snappy.parquet
│       ├── orders/extract_date=YYYY-MM-DD/part-*.snappy.parquet
│       ├── order_items/extract_date=YYYY-MM-DD/part-*.snappy.parquet
│       ├── payment_transactions/extract_date=YYYY-MM-DD/part-*.snappy.parquet
│       └── _metadata/
│           ├── watermark_customers/
│           ├── watermark_orders/
│           ├── watermark_order_items_order_item_id/
│           └── watermark_payment_transactions/
└── warehouse/
    ├── bronze/
    │   ├── products/
    │   ├── customers/
    │   ├── orders/
    │   ├── order_items/
    │   └── payment_transactions/
    ├── silver/
    │   ├── products/
    │   ├── customers/
    │   ├── orders/
    │   ├── order_items/
    │   └── payment_transactions/
    └── gold/
        ├── dim_customers/
        ├── dim_products/
        ├── fact_sales/
        └── mart_daily_sales/
```
