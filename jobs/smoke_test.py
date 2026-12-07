'''
docker exec -it banking-client spark-submit --master spark://spark-master-cole:7077 /home/spark/project/jobs/smoke_test.py
'''


import os
from pyspark.sql import SparkSession

# 1. Tạo SparkSession: "cổng vào" mọi thao tác Spark.
#    Cấu hình catalog `lakehouse` tự nạp từ conf/spark-defaults.conf (đã mount vào container).
spark = SparkSession.builder.appName("banking_smoke_test").getOrCreate()

df = (spark.read.format("jdbc")
      .option("url", f"jdbc:postgresql://postgres-cole:5432/{os.environ['BANKING_DB']}")
      .option("dbtable", "public.temp_table")             # tên bảng, có thể ghi kèm schema: public.xxx
      .option("user", os.environ["POSTGRES_USER"])
      .option("password", os.environ["POSTGRES_PASSWORD"])
      .option("driver", "org.postgresql.Driver")
      .load())

print("So dong doc tu Postgres:", df.count())
df.show()

# 3. Tạo namespace (tương đương schema) trong catalog Iceberg.
#    IF NOT EXISTS → chạy lại không lỗi.
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.temp")

# 4. Ghi DataFrame thành bảng Iceberg.
#    Tên đầy đủ gồm 3 phần: catalog.namespace.table
#    createOrReplace(): đã có bảng thì THAY THẾ → chạy lại không nhân đôi dữ liệu.
df.writeTo("lakehouse.temp.smoke_test").createOrReplace()

# 5. Đọc lại từ Iceberg để chứng minh ghi thành công.
#    Gợi ý: spark.table("<tên đầy đủ>") trả về DataFrame.
result = spark.table('lakehouse.temp.smoke_test')
print("So dong doc lai tu Iceberg:", result.count())
result.show()

spark.stop()