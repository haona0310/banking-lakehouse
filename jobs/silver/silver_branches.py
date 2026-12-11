"""
DE-04 Silver — banking_bronze.branches → banking_silver.branches
================================================================
Làm sạch: TRIM, thống nhất tên tỉnh, bỏ bản sao. Bảng nhỏ, không có dòng lỗi cần cách ly.

Chạy:
    docker exec banking-client spark-submit /home/spark/project/jobs/silver/silver_branches.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE_TABLE = "lakehouse.banking_bronze.branches"
TARGET_TABLE = "lakehouse.banking_silver.branches"

spark = SparkSession.builder.appName("silver_branches").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bronze = spark.table(SOURCE_TABLE)
bronze_rows = bronze.count()

# 1. Chuẩn hóa
#    - TRIM: ' BR007 ' → 'BR007'
#    - Tên tỉnh viết khác nhau → tên chuẩn ('HN' → 'Hà Nội', 'TP.HCM' → 'TP. Hồ Chí Minh')
province = F.trim("province")
clean = bronze.select(
    F.trim("branch_id").alias("branch_id"),
    F.trim("branch_name").alias("branch_name"),
    F.when(province == "HN", "Hà Nội")
     .when(province.isin("TP.HCM", "Hồ Chí Minh"), "TP. Hồ Chí Minh")
     .otherwise(province).alias("province"),
)

# 2. Bỏ bản sao giống hệt
silver = clean.dropDuplicates()

# 3. Ghi Silver (ghi đè toàn bảng, giống Bronze)
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.banking_silver")
silver.writeTo(TARGET_TABLE).createOrReplace()

# 4. Đối soát: bronze = silver + số dòng trùng đã bỏ
silver_rows = spark.table(TARGET_TABLE).count()
print(f"[INFO] branches: bronze={bronze_rows} | silver={silver_rows} | bỏ trùng={bronze_rows - silver_rows}")
spark.table(TARGET_TABLE).groupBy("province").count().orderBy("province").show()

spark.stop()
