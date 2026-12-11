"""
DE-04 Silver — banking_bronze.transactions → banking_silver.transactions (+ quarantine)
=====================================================================================
Bảng duy nhất có dòng lỗi phải CÁCH LY (quarantine). Chạy SAU silver_accounts.

Các bước (thứ tự quan trọng):
  1. Chuẩn hóa : TRIM, chữ thường, số tiền '1.500.000' → 1500000, parse 2 định dạng thời gian
  2. Bỏ trùng  : bản sao giống hệt — làm SAU khi TRIM thì mới bắt được bản sao chỉ khác khoảng trắng
  3. Gắn lỗi   : mỗi dòng nhận MỘT lý do lỗi đầu tiên nó vi phạm (hoặc NULL nếu sạch)
  4. Tách      : sạch → Silver ; có lỗi → transactions_quarantine
  5. Đối soát  : bronze = silver + quarantine + bỏ trùng

Giao dịch số tiền lớn (kịch bản AML) là dữ liệu HỢP LỆ → vào Silver bình thường.

Chạy:
    docker exec banking-client spark-submit /home/spark/project/jobs/silver/silver_transactions.py
Xem lỗi:
    SELECT reason, COUNT(*) FROM lakehouse.banking_silver.transactions_quarantine GROUP BY reason;
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SOURCE_TABLE = "lakehouse.banking_bronze.transactions"
ACCOUNTS_TABLE = "lakehouse.banking_silver.accounts"
TARGET_TABLE = "lakehouse.banking_silver.transactions"
QUARANTINE_TABLE = "lakehouse.banking_silver.transactions_quarantine"

DATA_CUTOFF = "2026-12-01 00:00:00"    # thời điểm chốt dữ liệu (giờ VN): giao dịch từ mốc này là "tương lai"

spark = SparkSession.builder.appName("silver_transactions").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bronze = spark.table(SOURCE_TABLE)
bronze_rows = bronze.count()

# ── 1. Chuẩn hóa ──────────────────────────────────────────────────────────────
amount = F.trim("amount")
ttime = F.trim("transaction_time")
clean = bronze.select(
    F.trim("transaction_id").alias("transaction_id"),
    F.trim("account_id").alias("account_id"),
    F.lower(F.trim("transaction_type")).alias("transaction_type"),
    # '1.500.000' → bỏ dấu chấm; chuỗi không phải số → NULL khi đổi kiểu
    F.regexp_replace(amount, r"\.", "").cast("decimal(18,0)").alias("amount"),
    # 2 định dạng: '2026-01-05 10:23:11+07:00' (chuẩn) và '05/01/2026 10:23:11' (lỗi, hiểu là giờ VN)
    F.coalesce(F.to_timestamp(ttime, "yyyy-MM-dd HH:mm:ssXXX"),
               F.to_timestamp(ttime, "dd/MM/yyyy HH:mm:ss")).alias("transaction_time"),
    F.lower(F.trim("status")).alias("status"),
)

# ── 2. Bỏ bản sao giống hệt ───────────────────────────────────────────────────
dedup = clean.dropDuplicates()
dedup_removed = bronze_rows - dedup.count()

# ── 3. Gắn lỗi ────────────────────────────────────────────────────────────────
# Lấy ngày mở tài khoản để kiểm tra: tài khoản có tồn tại không, giao dịch có trước ngày mở không
accounts = spark.table(ACCOUNTS_TABLE).select("account_id", "open_date")
# Một transaction_id còn > 1 dòng sau khi bỏ trùng → cùng ID nhưng nội dung khác → xung đột
id_count = F.count("*").over(Window.partitionBy("transaction_id"))

c = F.col
checked = (
    dedup.join(accounts, on="account_id", how="left")      # left: giữ cả giao dịch mồ côi để gắn lỗi
    .withColumn("id_count", id_count)
    .withColumn("reason",
        F.when(c("transaction_id").isNull() | c("account_id").isNull(), "MISSING_ID")
         .when(c("open_date").isNull(), "ACCOUNT_NOT_FOUND")
         .when(c("amount").isNull() | (c("amount") <= 0), "INVALID_AMOUNT")
         .when(c("transaction_time").isNull(), "INVALID_TIME")
         .when(~c("transaction_type").isin("deposit", "withdrawal", "payment"), "INVALID_TYPE")
         .when(~c("status").isin("success", "pending", "failed"), "INVALID_STATUS")
         .when(F.to_date("transaction_time") < c("open_date"), "BEFORE_OPEN_DATE")
         .when(c("transaction_time") >= F.lit(DATA_CUTOFF).cast("timestamp"), "FUTURE_TIME")
         .when(c("id_count") > 1, "DUPLICATE_ID_CONFLICT"))            # không có lỗi → NULL
)

COLUMNS = ["transaction_id", "account_id", "transaction_type", "amount", "transaction_time", "status"]

# ── 4. Tách Silver / quarantine ───────────────────────────────────────────────
silver = (checked.where(c("reason").isNull())
          .select(*COLUMNS, F.to_date("transaction_time").alias("transaction_date")))   # ngày VN, Gold dùng cột này
quarantine = checked.where(c("reason").isNotNull()).select(*COLUMNS, "reason")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_silver")
silver.writeTo(TARGET_TABLE).createOrReplace()
quarantine.writeTo(QUARANTINE_TABLE).createOrReplace()

# ── 5. Đối soát ───────────────────────────────────────────────────────────────
silver_rows = spark.table(TARGET_TABLE).count()
quarantine_rows = spark.table(QUARANTINE_TABLE).count()
ok = bronze_rows == silver_rows + quarantine_rows + dedup_removed

print(f"[INFO] transactions: bronze={bronze_rows} | silver={silver_rows} | "
      f"quarantine={quarantine_rows} | bỏ trùng={dedup_removed} → {'OK' if ok else 'LỆCH'}")
spark.table(QUARANTINE_TABLE).groupBy("reason").count().orderBy("reason").show()

if not ok:
    raise RuntimeError("Đối soát lệch: bronze != silver + quarantine + bỏ trùng")

spark.stop()
