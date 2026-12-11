"""
DE-06 Kiểm thử — ĐỐI SOÁT XUYÊN TẦNG: landing → Bronze → Silver → Gold
=====================================================================
Câu hỏi: dữ liệu có bị MẤT hoặc THỪA khi đi qua các tầng không?

Kiểm tra:
  1. landing = Bronze                         (Bronze chép nguyên vẹn, không mất dòng nào)
  2. Bronze  = Silver + quarantine + bỏ trùng (mỗi dòng Bronze đi đúng 1 trong 3 ngả)
  3. Khóa chính ở Silver là duy nhất          (không còn ID trùng sau làm sạch)
  4. Tổng giao dịch ở Gold = số dòng Silver   (gom nhóm không làm mất / nhân bản giao dịch)

"Bỏ trùng" được ĐẾM LẠI ĐỘC LẬP ở đây (TRIM + chữ thường mọi cột rồi đếm dòng khác nhau),
không lấy từ job Silver — để phép kiểm tra không tự xác nhận chính nó.

Chạy SAU khi đã chạy đủ Bronze → Silver → Gold:
    docker exec banking-client spark-submit /home/spark/project/tests/check_reconciliation.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE = "lakehouse.banking_bronze"
SILVER = "lakehouse.banking_silver"
GOLD = "lakehouse.banking_gold"

JDBC_URL = f"jdbc:postgresql://postgres-cole:5432/{os.environ['BANKING_DB']}"
JDBC_PROPS = {"user": os.environ["POSTGRES_USER"], "password": os.environ["POSTGRES_PASSWORD"],
              "driver": "org.postgresql.Driver"}

# Cột nghiệp vụ của từng bảng (không tính cột metadata _batch_id, _ingested_at...)
COLUMNS = {
    "branches": ["branch_id", "branch_name", "province"],
    "customers": ["customer_id", "full_name", "birth_date", "email"],
    "accounts": ["account_id", "customer_id", "branch_id", "account_type", "open_date", "status"],
    "transactions": ["transaction_id", "account_id", "transaction_type", "amount", "transaction_time", "status"],
}
PRIMARY_KEY = {"branches": "branch_id", "customers": "customer_id",
               "accounts": "account_id", "transactions": "transaction_id"}

spark = SparkSession.builder.appName("check_reconciliation").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

results = []          # (kiểm tra, giá trị trái, giá trị phải, đạt?)


def check(name, left, right):
    results.append((name, left, right, left == right))


def landing_count(table):
    """Đếm ngay trong Postgres, chỉ trả về 1 dòng."""
    query = f"(SELECT count(*) AS n FROM landing.{table}) t"
    return spark.read.jdbc(JDBC_URL, query, properties=JDBC_PROPS).first()["n"]


for table, cols in COLUMNS.items():
    bronze = spark.table(f"{BRONZE}.{table}")
    silver = spark.table(f"{SILVER}.{table}")

    n_landing = landing_count(table)
    n_bronze = bronze.count()
    n_silver = silver.count()
    # Chỉ bảng transactions có quarantine
    n_quarantine = spark.table(f"{SILVER}.transactions_quarantine").count() if table == "transactions" else 0
    # Đếm lại số bản trùng: chuẩn hóa nhẹ (TRIM + chữ thường) mọi cột rồi đếm số dòng khác nhau
    n_distinct = bronze.select([F.lower(F.trim(c)).alias(c) for c in cols]).distinct().count()
    n_dedup = n_bronze - n_distinct

    check(f"{table}: landing = bronze", n_landing, n_bronze)
    check(f"{table}: bronze = silver + quarantine + bỏ trùng ({n_silver}+{n_quarantine}+{n_dedup})",
          n_bronze, n_silver + n_quarantine + n_dedup)
    pk = PRIMARY_KEY[table]
    check(f"{table}: {pk} ở Silver là duy nhất", silver.select(pk).distinct().count(), n_silver)

# Gold: tổng giao dịch sau khi gom nhóm phải bằng số dòng Silver
n_silver_tx = spark.table(f"{SILVER}.transactions").count()
gold_daily = spark.table(f"{GOLD}.daily_transaction_summary").agg(F.sum("total_txn")).first()[0]
gold_feat = spark.table(f"{GOLD}.account_daily_risk_features").agg(F.sum("txn_count")).first()[0]
check("gold: tổng total_txn (daily_transaction_summary) = silver", gold_daily, n_silver_tx)
check("gold: tổng txn_count (account_daily_risk_features) = silver", gold_feat, n_silver_tx)

# ── Báo cáo ───────────────────────────────────────────────────────────────────
print("\n" + "=" * 100)
print(f"{'KIỂM TRA':<72}{'TRÁI':>10}{'PHẢI':>10}   KẾT QUẢ")
print("-" * 100)
for name, left, right, ok in results:
    print(f"{name:<72}{left:>10,}{right:>10,}   {'PASS' if ok else 'FAIL'}")
print("=" * 100)

failed = [r for r in results if not r[3]]
print(f"[INFO] {len(results) - len(failed)}/{len(results)} kiểm tra đạt")

if failed:
    raise RuntimeError(f"{len(failed)} kiểm tra không đạt")

spark.stop()
