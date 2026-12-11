from spark_session import create_spark_session 

spark = create_spark_session()

# อ่านข้อมูลจาก Bronze
spark.read.table("lakehouse.bronze.orders").show(5)

# ดูประวัติ Snapshot (แต่ละครั้งที่เขียนข้อมูล)
spark.sql("SELECT snapshot_id, committed_at, operation FROM lakehouse.bronze.orders.snapshots").show()