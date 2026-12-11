"""
DE-04 Silver — banking_bronze.customers → banking_silver.customers
==================================================================
Làm sạch: TRIM, email rỗng/'N/A' → NULL, đổi kiểu ngày sinh, bỏ bản sao.
Gắn cờ (KHÔNG loại bỏ) email sai định dạng — email sai không làm sai giao dịch.

Chạy:
    docker exec banking-client spark-submit /home/spark/project/jobs/silver/silver_customers.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE_TABLE = "lakehouse.banking_bronze.customers"
TARGET_TABLE = "lakehouse.banking_silver.customers"
EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"    # có đúng 1 '@', có dấu chấm sau '@', không khoảng trắng

spark = SparkSession.builder.appName("silver_customers").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bronze = spark.table(SOURCE_TABLE)
bronze_rows = bronze.count()

# 1. Chuẩn hóa
email = F.trim("email")
clean = bronze.select(
    F.trim("customer_id").alias("customer_id"),
    F.trim("full_name").alias("full_name"),
    F.to_date(F.trim("birth_date"), "yyyy-MM-dd").alias("birth_date"),
    F.when(email.isin("", "N/A"), None).otherwise(email).alias("email"),
)

# 2. Bỏ bản sao giống hệt
dedup = clean.dropDuplicates()

# 3. Gắn cờ email sai định dạng (email NULL thì không tính là sai)
silver = dedup.withColumn("is_email_invalid", F.col("email").isNotNull() & ~F.col("email").rlike(EMAIL_REGEX))

# 4. Ghi Silver
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_silver")
silver.writeTo(TARGET_TABLE).createOrReplace()

# 5. Đối soát
s = spark.table(TARGET_TABLE)
silver_rows = s.count()
print(f"[INFO] customers: bronze={bronze_rows} | silver={silver_rows} | bỏ trùng={bronze_rows - silver_rows}")
print(f"[INFO] email sai định dạng (gắn cờ) = {s.where('is_email_invalid').count()} | "
      f"email NULL = {s.where('email IS NULL').count()}")

spark.stop()
