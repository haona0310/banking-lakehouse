"""
DE-05 Gold — banking_silver.transactions → banking_gold.account_daily_risk_features
==================================================================================
Grain: MỖI DÒNG = MỘT TÀI KHOẢN × MỘT NGÀY CÓ GIAO DỊCH.
Người dùng: đội mô hình rủi ro — bảng đặc trưng (feature) làm đầu vào cho quy tắc AML và mô hình sau này.

Đặc trưng (tính trên MỌI trạng thái giao dịch — giao dịch thất bại cũng là tín hiệu rủi ro):
  txn_count               : số giao dịch trong ngày
  success_amount          : tổng tiền giao dịch thành công
  max_amount              : số tiền lớn nhất trong ngày
  failed_count            : số giao dịch thất bại
  large_txn_count         : số giao dịch >= 400 triệu                    (dùng cho R-A)
  near_threshold_count    : số giao dịch 360 triệu – dưới 400 triệu      (dùng cho R-B)
  near_threshold_7d       : tổng near_threshold_count của 7 ngày gần nhất, TÍNH CẢ HÔM NAY (R-B)
  days_since_prev_txn     : số ngày từ giao dịch trước đó đến giao dịch đầu tiên hôm nay (R-C)

Nguyên tắc POINT-IN-TIME: đặc trưng của ngày D chỉ dùng dữ liệu ĐẾN HẾT ngày D.
→ Mọi cửa sổ (window) chỉ nhìn về QUÁ KHỨ (lag, 6 ngày trước → hôm nay), không nhìn tương lai.

Chạy:
    docker exec banking-client spark-submit /home/spark/project/jobs/gold/gold_account_daily_features.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE_TABLE = "lakehouse.banking_silver.transactions"
TARGET_TABLE = "lakehouse.banking_gold.account_daily_risk_features"

LARGE_AMOUNT = 400_000_000          # ngưỡng giao dịch giá trị lớn (QĐ 11/2023/QĐ-TTg)
NEAR_LOW = 360_000_000              # 90% ngưỡng — "sát dưới ngưỡng" (giả định thiết kế)

spark = SparkSession.builder.appName("gold_account_daily_features").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

silver_rows = spark.table(SOURCE_TABLE).count()
features = spark.sql(f"""
    WITH daily AS (
        SELECT
            account_id,
            transaction_date,
            COUNT(*)                                                       AS txn_count,
            COALESCE(SUM(CASE WHEN status = 'success' THEN amount END), 0) AS success_amount,
            MAX(amount)                                                    AS max_amount,
            SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END)             AS failed_count,
            SUM(CASE WHEN amount >= {LARGE_AMOUNT} THEN 1 ELSE 0 END)      AS large_txn_count,
            SUM(CASE WHEN amount >= {NEAR_LOW} AND amount < {LARGE_AMOUNT}
                     THEN 1 ELSE 0 END)                                    AS near_threshold_count,
            MIN(transaction_time)                                          AS first_txn_time,
            MAX(transaction_time)                                          AS last_txn_time
        FROM {SOURCE_TABLE}
        GROUP BY account_id, transaction_date
    )
    SELECT
        account_id,
        transaction_date,
        txn_count,
        success_amount,
        max_amount,
        failed_count,
        large_txn_count,
        near_threshold_count,

        SUM(near_threshold_count) OVER (
            PARTITION BY account_id
            ORDER BY DATEDIFF(transaction_date, DATE '1970-01-01')
            RANGE BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS near_threshold_7d,

        FLOOR(
            (CAST(first_txn_time AS BIGINT)
             - CAST(LAG(last_txn_time) OVER (PARTITION BY account_id ORDER BY transaction_date) AS BIGINT)
            ) / 86400
        ) AS days_since_prev_txn
    FROM daily
""")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_gold")
features.writeTo(TARGET_TABLE).createOrReplace()

# Đối soát: tổng txn_count phải bằng số dòng Silver
f = spark.table(TARGET_TABLE)
total = f.agg(F.sum("txn_count")).first()[0]
print(f"[INFO] account_daily_risk_features: {f.count()} dòng (tài khoản × ngày) | "
      f"tổng giao dịch={total} | silver={silver_rows} → {'OK' if total == silver_rows else 'LỆCH'}")
f.where("large_txn_count > 0 OR near_threshold_7d >= 3").orderBy("account_id", "transaction_date").show(5)

if total != silver_rows:
    raise RuntimeError("Tổng txn_count khác số dòng Silver")

spark.stop()
