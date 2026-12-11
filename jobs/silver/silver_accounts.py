"""
DE-04 Silver — banking_bronze.accounts → banking_silver.accounts
================================================================
Làm sạch: TRIM mã, account_type/status về chữ thường, đổi kiểu ngày mở, bỏ bản sao.

Vì sao TRIM account_id quan trọng? Bronze có ' ACC000123 '. Không TRIM thì giao dịch
của tài khoản này sẽ không khớp khi join ở silver_transactions → bị coi nhầm là mồ côi.

Chạy (TRƯỚC silver_transactions):
    docker exec banking-client spark-submit /home/spark/project/jobs/silver/silver_accounts.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE_TABLE = "lakehouse.banking_bronze.accounts"
TARGET_TABLE = "lakehouse.banking_silver.accounts"

spark = SparkSession.builder.appName("silver_accounts").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bronze = spark.table(SOURCE_TABLE)
bronze_rows = bronze.count()

# 1. Chuẩn hóa
clean = bronze.select(
    F.trim("account_id").alias("account_id"),
    F.trim("customer_id").alias("customer_id"),
    F.trim("branch_id").alias("branch_id"),
    F.lower(F.trim("account_type")).alias("account_type"),     # 'CHECKING' → 'checking'
    F.to_date(F.trim("open_date"), "yyyy-MM-dd").alias("open_date"),
    F.lower(F.trim("status")).alias("status"),                 # 'Active' → 'active'
)

# 2. Bỏ bản sao giống hệt
silver = clean.dropDuplicates()

# 3. Ghi Silver
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_silver")
silver.writeTo(TARGET_TABLE).createOrReplace()

# 4. Đối soát
silver_rows = spark.table(TARGET_TABLE).count()
print(f"[INFO] accounts: bronze={bronze_rows} | silver={silver_rows} | bỏ trùng={bronze_rows - silver_rows}")
spark.table(TARGET_TABLE).groupBy("account_type", "status").count().orderBy("account_type", "status").show()

spark.stop()
