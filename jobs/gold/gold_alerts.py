"""
DE-05 Gold — banking_gold.account_daily_risk_features → banking_gold.aml_alerts

Grain: MỖI DÒNG = MỘT TÀI KHOẢN × MỘT NGÀY × MỘT QUY TẮC bị kích hoạt.
Người dùng: chuyên viên tuân thủ — mỗi sáng xem danh sách tài khoản cần xem xét, KÈM LÝ DO.
Chạy SAU gold_account_daily_features (quy tắc dựa trên bảng đặc trưng).

3 quy tắc (xét mọi trạng thái giao dịch):
  R-A  Giao dịch giá trị lớn : large_txn_count >= 1  (giao dịch >= 400 triệu — mô phỏng QĐ 11/2023/QĐ-TTg)
  R-B  Chia nhỏ giao dịch    : near_threshold_7d >= 3 (>= 3 giao dịch 360–<400 triệu trong 7 ngày — giả định)
  R-C  Tài khoản ngủ đông    : days_since_prev_txn >= 90 VÀ max_amount >= 100 triệu (giả định)

Cảnh báo phải GIẢI THÍCH ĐƯỢC: mỗi dòng ghi giá trị đo được (metric_value) và ngưỡng (threshold).

Chạy:
    docker exec banking-client spark-submit /home/spark/project/jobs/gold/gold_alerts.py
"""

from pyspark.sql import SparkSession

SOURCE_TABLE = "lakehouse.banking_gold.account_daily_risk_features"
TARGET_TABLE = "lakehouse.banking_gold.alerts"

spark = SparkSession.builder.appName("gold_alerts").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Mỗi quy tắc là một khối SELECT cùng cấu trúc, nối lại bằng UNION ALL.
# Muốn thêm quy tắc mới: chép một khối, đổi rule_id, giá trị đo, ngưỡng, mô tả và điều kiện WHERE.
all_alerts = spark.sql(f"""
    -- R-A: Giao dịch giá trị lớn
    SELECT account_id,
           transaction_date                   AS alert_date,
           'R-A'                              AS rule_id,
           CAST(max_amount AS DECIMAL(18,0))  AS metric_value,
           CAST(400000000 AS DECIMAL(18,0))   AS threshold,
           'Có giao dịch >= 400 triệu VND (metric = số tiền lớn nhất trong ngày)' AS description
    FROM {SOURCE_TABLE}
    WHERE large_txn_count >= 1

    UNION ALL

    -- R-B: Chia nhỏ giao dịch
    SELECT account_id,
           transaction_date,
           'R-B',
           CAST(near_threshold_7d AS DECIMAL(18,0)),
           CAST(3 AS DECIMAL(18,0)),
           'Nhiều giao dịch 360–<400 triệu trong 7 ngày (metric = số giao dịch)'
    FROM {SOURCE_TABLE}
    WHERE near_threshold_7d >= 3

    UNION ALL

    -- R-C: Tài khoản ngủ đông hoạt động lại
    SELECT account_id,
           transaction_date,
           'R-C',
           CAST(days_since_prev_txn AS DECIMAL(18,0)),
           CAST(90 AS DECIMAL(18,0)),
           'Hoạt động lại sau >= 90 ngày với giao dịch >= 100 triệu (metric = số ngày nghỉ)'
    FROM {SOURCE_TABLE}
    WHERE days_since_prev_txn >= 90
      AND max_amount >= 100000000
""").selectExpr("*", "current_timestamp() AS created_at")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_gold")
all_alerts.writeTo(TARGET_TABLE).createOrReplace()

print(f"[INFO] aml_alerts: {spark.table(TARGET_TABLE).count()} cảnh báo")
print("[INFO] Số cảnh báo và số TÀI KHOẢN bị cảnh báo theo quy tắc:")
spark.sql(f"""
    SELECT rule_id,
           COUNT(*)                   AS alerts,
           COUNT(DISTINCT account_id) AS accounts
    FROM {TARGET_TABLE}
    GROUP BY rule_id
    ORDER BY rule_id
""").show()
spark.sql(f"SELECT * FROM {TARGET_TABLE} ORDER BY alert_date, rule_id LIMIT 5").show(truncate=False)

spark.stop()
