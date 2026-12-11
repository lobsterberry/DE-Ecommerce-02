# ER diagram ของร้านค้าอีคอมเมิร์ซจำลอง

แผนภาพแสดงตาราง คีย์ และความสัมพันธ์ตาม [schema.sql](../schema.sql)

```mermaid
erDiagram
    customers ||..o{ orders : "สั่งซื้อ"
    orders ||--o{ order_items : "มีรายการสินค้า"
    products ||--o{ order_items : "ปรากฏในรายการ"
    orders ||..o{ payment_transactions : "มีการพยายามชำระเงิน"

    customers {
        bigint customer_id PK
        text display_name
        text email UK
        timestamptz created_at
    }

    products {
        integer product_id PK
        text name
        numeric unit_price "numeric(12,2)"
        timestamptz created_at
    }

    orders {
        text order_id PK
        bigint customer_id FK
        text status
        numeric total_amount "numeric(14,2)"
        timestamptz created_at
        timestamptz updated_at
    }

    order_items {
        bigint order_item_id PK "identity"
        text order_id FK
        integer product_id FK
        integer quantity
        numeric unit_price "numeric(12,2)"
    }

    payment_transactions {
        bigint transaction_id PK
        text order_id FK
        text status
        numeric amount "numeric(14,2)"
        timestamptz attempted_at
    }

    seed_runs {
        text kind
        date start_date
        date end_date PK
        jsonb changes
        timestamptz recorded_at
    }
```

- `order_items` ใช้ `order_item_id` ที่ PostgreSQL สร้างให้อัตโนมัติเป็นคีย์หลัก และกำหนดให้ `(order_id, product_id)` ไม่ซ้ำ สินค้าชนิดเดียวกันจึงมีได้หนึ่งแถวต่อออเดอร์ โดย `quantity` เก็บจำนวนชิ้น และ `unit_price` เก็บราคาต่อชิ้น ณ เวลาสั่งซื้อ
- ออเดอร์หนึ่งมีธุรกรรมชำระเงินที่ล้มเหลวได้หลายครั้ง ดัชนี `one_success_per_order` จำกัดให้มีธุรกรรมที่มีสถานะ `succeeded` ได้สูงสุดหนึ่งครั้งต่อออเดอร์
- `seed_runs` บันทึกผลแต่ละรอบการสร้างข้อมูลแยกจากตารางธุรกิจ โดยใช้วันสิ้นสุดรอบ (`end_date`) เป็นคีย์หลัก
