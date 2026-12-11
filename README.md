# Banking Lakehouse — Batch ETL Pipeline

Pipeline ETL theo lô cho dữ liệu ngân hàng **giả lập**: trích xuất từ PostgreSQL, làm sạch và tổng hợp bằng Spark, lưu vào lakehouse Apache Iceberg theo mô hình **Bronze → Silver → Gold**, đầu ra là bảng tổng hợp và cảnh báo giao dịch đáng ngờ (AML).

> Dữ liệu do script sinh ra (seed cố định), không phải dữ liệu thật. Đây là dự án học tập.

---

## Chu trình ETL

```mermaid
flowchart LR
    G[Script sinh dữ liệu] --> C[(PostgreSQL<br/>core · sạch)]
    C -->|gieo lỗi| L[(PostgreSQL<br/>landing · bẩn)]
    L -->|Extract<br/>Spark JDBC| B[Bronze<br/>nguyên trạng]
    B -->|Transform<br/>chuẩn hóa, bỏ trùng| S[Silver<br/>dữ liệu sạch]
    B -->|bản ghi lỗi| Q[Quarantine<br/>kèm lý do]
    S -->|Load<br/>tổng hợp| D[Gold<br/>tổng hợp theo ngày]
    S --> F[Gold<br/>đặc trưng rủi ro]
    F -->|3 quy tắc| A[Gold<br/>cảnh báo AML]
```

| Bước | Tầng | Việc làm | Số dòng giao dịch |
|---|---|---|---|
| Nguồn | PostgreSQL `core` | Dữ liệu sạch, đủ ràng buộc: 10 chi nhánh, 1.000 khách hàng, 1.500 tài khoản, 12 tháng giao dịch | 100.000 |
| Nguồn | PostgreSQL `landing` | Bản sao của `core` cộng lỗi gieo có chủ đích, mọi cột là chuỗi | 100.230 |
| **Extract** | Bronze (Iceberg) | Chép nguyên trạng từ `landing`, thêm `_batch_id`, `_ingested_at`, `_source_table` | 100.230 |
| **Transform** | Silver (Iceberg) | Chuẩn hóa, bỏ bản trùng, tách bản ghi lỗi sang quarantine | 99.510 sạch · 540 cách ly · 180 trùng |
| **Load** | Gold (Iceberg) | 3 bảng phục vụ người dùng cuối | Tổng = 99.510 |

---

## Transform — xử lý dữ liệu bẩn ở Silver

| Cách xử lý | Áp dụng cho |
|---|---|
| **Chuẩn hóa** | Khoảng trắng thừa, chữ hoa/thường lẫn lộn, số tiền và ngày sai định dạng, tên tỉnh không thống nhất (`HN` → `Hà Nội`), email rỗng hoặc `N/A` → NULL |
| **Bỏ trùng** | Bản ghi giống hệt nhau |
| **Gắn cờ** (vẫn giữ ở Silver) | Email sai định dạng, khách chưa đủ 18 tuổi khi mở tài khoản |
| **Cách ly** (sang quarantine) | Thiếu mã, cùng mã khác nội dung, tài khoản không tồn tại, số tiền NULL/0/âm, sai giá trị danh mục, giao dịch trước ngày mở tài khoản hoặc ở tương lai |

---

## Load — tầng Gold

| Bảng | Mỗi dòng là | Kết quả |
|---|---|---|
| `daily_transaction_summary` | Một ngày | 365 ngày |
| `account_daily_risk_features` | Một tài khoản × một ngày có giao dịch | 84.359 dòng |
| `aml_alerts` | Một tài khoản × một ngày × một quy tắc | 61 cảnh báo, 36 tài khoản |

| Mã | Quy tắc cảnh báo |
|---|---|
| R-A | Có giao dịch ≥ 400 triệu VND (mô phỏng ngưỡng của QĐ 11/2023/QĐ-TTg) |
| R-B | ≥ 3 giao dịch từ 360 đến dưới 400 triệu trong 7 ngày |
| R-C | Không giao dịch ≥ 90 ngày rồi có giao dịch ≥ 100 triệu |

---

## Đối soát

| Kiểm tra | Kết quả (giao dịch) |
|---|---|
| landing = Bronze | 100.230 = 100.230 |
| Bronze = Silver + quarantine + bản trùng | 100.230 = 99.510 + 540 + 180 |
| Mã giao dịch ở Silver là duy nhất | 99.510 mã / 99.510 dòng |
| Tổng giao dịch ở Gold = Silver | 99.510 = 99.510 |

---

## Công nghệ

PostgreSQL · Apache Spark (PySpark) · Apache Iceberg + REST catalog · MinIO · Python · Docker

## Cấu trúc thư mục

```text
sql/                  Tạo bảng nguồn (core, landing)
data_generator/       Sinh dữ liệu sạch; gieo lỗi vào landing
jobs/bronze/          Extract:   landing → Bronze
jobs/silver/          Transform: Bronze → Silver + quarantine
jobs/gold/            Load:      Silver → 3 bảng Gold
tests/                Đối soát xuyên tầng
```

## Thứ tự chạy

```text
1. Tạo bảng nguồn            sql/create_source_tables.sql
2. Sinh dữ liệu, gieo lỗi    data_generator/generate_data.py → inject_errors.py
3. Bronze                    jobs/bronze/  (branches → customers → accounts → transactions)
4. Silver                    jobs/silver/  (branches → customers → accounts → transactions)
5. Gold                      jobs/gold/    (daily_summary → account_daily_features → aml_alerts)
6. Đối soát                  tests/check_reconciliation.py
```

## Hướng phát triển

- Tự động hóa toàn bộ chu trình bằng **Apache Airflow**: mỗi job là một task, chạy theo lịch hằng ngày, đúng thứ tự phụ thuộc Bronze → Silver → Gold → đối soát.
