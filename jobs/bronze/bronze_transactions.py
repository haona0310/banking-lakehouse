"""
Chạy (cmd, từ thư mục dự án):
    docker exec banking-client spark-submit /home/spark/project/jobs/bronze/bronze_transactions.py
"""

import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Mã lô nạp ─────────────────────────────────────────────────────────────────
# Mỗi lần chạy job = một lô, mã lô là thời điểm chạy (vd 20261211_220501).
BATCH_ID = datetime.now().strftime("%Y%m%d_%H%M%S")

# ── Config ────────────────────────────────────────────────────────────────────
SOURCE_TABLE = "landing.transactions"
TARGET_NS = "lakehouse.banking_bronze"
TARGET_TABLE = f"{TARGET_NS}.transactions"

# Mật khẩu đọc từ biến môi trường (file .env) — KHÔNG ghi thẳng vào code như lab mẫu
JDBC_URL = f"jdbc:postgresql://postgres-cole:5432/{os.environ['BANKING_DB']}"
JDBC_PROPS = {
    "user":     os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"],
    "driver":   "org.postgresql.Driver",
}

# ── SparkSession ──────────────────────────────────────────────────────────────
spark = SparkSession.builder.appName(f"bronze_transactions_{BATCH_ID}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")      # bớt log INFO → không cần "2>nul" vẫn dễ đọc

print("[INFO] ── DE-03 Bronze: transactions ─────────────────────────────")
print(f"[INFO] batch_id = {BATCH_ID}")
print(f"[INFO] Nguồn    : {SOURCE_TABLE} (Postgres)")
print(f"[INFO] Đích     : {TARGET_TABLE} (Iceberg)")

# ── 1. Đọc TOÀN BỘ bảng nguồn ────────────────────────────────────────────────
# Liệt kê cột tường minh thay vì SELECT *: nguồn có thêm cột lạ thì Bronze không tự đổi theo.
# Mọi cột ở landing là TEXT → Spark đọc thành string, giữ nguyên giá trị gốc.
df_src = spark.read.jdbc(
    url=JDBC_URL,
    table="""(
        SELECT transaction_id, account_id, transaction_type, amount, transaction_time, status
        FROM {src}
    ) AS t""".format(src=SOURCE_TABLE),
    properties=JDBC_PROPS,
)

# Lưu ý Spark "lười": count() đọc Postgres một lần, writeTo() bên dưới đọc LẠI lần nữa.
# landing đứng yên nên hai lần đọc giống nhau; nguồn thay đổi liên tục thì phải chốt snapshot.
src_count = df_src.count()
print(f"[INFO] Đọc từ Postgres: {src_count:,} dòng")

# ── 2. Thêm metadata ──────────────────────────────────────────────────────────
# _batch_id     : dòng này thuộc lần nạp nào
# _ingested_at  : thời điểm nạp — cột DUY NHẤT thay đổi giữa các lần chạy lại
# _source_table : dòng này lấy từ bảng nguồn nào
df_out = (
    df_src
    .withColumn("_batch_id", F.lit(BATCH_ID))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_table", F.lit(SOURCE_TABLE))
)

# ── 3. Ghi Iceberg Bronze ─────────────────────────────────────────────────────
# createOrReplace(): chưa có bảng → tạo; có rồi → THAY toàn bộ (một snapshot mới).
# Rerun cùng dữ liệu → cùng số dòng → IDEMPOTENT. Snapshot cũ vẫn còn để truy vết.
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {TARGET_NS}")
df_out.writeTo(TARGET_TABLE).createOrReplace()

# ── 4. Verify: đối soát số dòng ───────────────────────────────────────────────
dst_count = spark.table(TARGET_TABLE).count()
print(f"[INFO] Đích {TARGET_TABLE}: {dst_count:,} dòng")

if dst_count != src_count:
    raise RuntimeError(f"[ERROR] Số dòng không khớp! Nguồn={src_count}, Đích={dst_count}")

# Bằng chứng Bronze KHÔNG làm sạch: ID có khoảng trắng thừa vẫn còn nguyên
dirty_ids = spark.table(TARGET_TABLE).where(F.col("transaction_id") != F.trim("transaction_id")).count()
print(f"[INFO] transaction_id có khoảng trắng thừa (giữ nguyên ở Bronze): {dirty_ids}")

# ── 5. Quan sát: schema và lịch sử snapshot ──────────────────────────────────
print("\n[INFO] Schema bảng Bronze (mọi cột nghiệp vụ là string):")
spark.table(TARGET_TABLE).printSchema()

print("[INFO] Lịch sử snapshot (mỗi lần chạy thêm một dòng):")
spark.sql(f"""
    SELECT committed_at, snapshot_id, operation
    FROM {TARGET_TABLE}.snapshots
    ORDER BY committed_at
""").show(truncate=False)

print(f"[INFO] DE-03 Bronze transactions hoàn thành | batch_id={BATCH_ID} | {dst_count:,} dòng = nguồn")
spark.stop()
