"""
DE-05 Gold — banking_silver.transactions → banking_gold.daily_transaction_summary

Grain: MỖI DÒNG = MỘT NGÀY (transaction_date, giờ Việt Nam).
Người dùng: ban điều hành / vận hành — mỗi ngày bao nhiêu giao dịch, thành công bao nhiêu.
Vai trò kỹ thuật: TỔNG KIỂM SOÁT — tổng số giao dịch của bảng này phải bằng số dòng Silver.

Chỉ số:
  total_txn      : tổng giao dịch hợp lệ (success + pending + failed)
  success_txn, pending_txn, failed_txn
  success_amount : tổng tiền của giao dịch THÀNH CÔNG (không phải doanh thu hay dòng tiền ròng)
  success_rate   : success_txn / total_txn (mẫu số 0 → NULL)

Chạy:
    docker exec banking-client spark-submit /home/spark/project/jobs/gold/gold_daily_summary.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE_TABLE = "lakehouse.banking_silver.transactions"
TARGET_TABLE = "lakehouse.banking_gold.daily_transaction_summary"

spark = SparkSession.builder.appName("gold_daily_summary").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

silver_rows = spark.table(SOURCE_TABLE).count()

# Bước 1 (CTE "counts"): đếm giao dịch theo ngày và theo trạng thái.
# Bước 2: tính tỷ lệ thành công từ kết quả bước 1 (mẫu số 0 → NULL).
daily = spark.sql(f"""
    WITH counts AS (
        SELECT
            transaction_date,
            COUNT(*)                                                 AS total_txn,
            SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END)      AS success_txn,
            SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END)      AS pending_txn,
            SUM(CASE WHEN status = 'failed'  THEN 1 ELSE 0 END)      AS failed_txn,
            COALESCE(SUM(CASE WHEN status = 'success' THEN amount END), 0) AS success_amount
        FROM {SOURCE_TABLE}
        GROUP BY transaction_date
    )
    SELECT
        *,
        CASE WHEN total_txn > 0 THEN ROUND(success_txn / total_txn, 4) END AS success_rate
    FROM counts
    ORDER BY transaction_date
""")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_gold")
daily.writeTo(TARGET_TABLE).createOrReplace()

# Đối soát: tổng giao dịch theo ngày phải bằng số dòng Silver (không mất, không nhân bản)
g = spark.table(TARGET_TABLE)
gold_total = g.agg(F.sum("total_txn")).first()[0]
print(f"[INFO] daily_transaction_summary: {g.count()} ngày | tổng giao dịch={gold_total} | silver={silver_rows} → "
      f"{'OK' if gold_total == silver_rows else 'LỆCH'}")
g.orderBy("transaction_date").show(5)

if gold_total != silver_rows:
    raise RuntimeError("Tổng giao dịch Gold khác số dòng Silver")

spark.stop()
