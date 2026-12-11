from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import csv

spark = SparkSession.builder \
    .appName("Z10 - Haber Veri Kalitesi") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

df = spark.read.json("s3a://ham/haber/")

fields = [
    "haber_id", "olay_zamani", "kaynak",
    "kategori", "baslik", "metin"
]

def invalid(field):
    return F.col(field).isNull() | (
        F.trim(F.col(field)) == ""
    )

df = df.withColumn(
    "timestamp", F.to_timestamp("olay_zamani")
).cache()

total = df.count()
results = [("toplam_kayit", total)]

for field in fields:
    count = df.filter(invalid(field)).count()
    results.append(("eksik_" + field, count))

invalid_time = df.filter(
    F.col("timestamp").isNull()
).count()

results.append(("gecersiz_zaman", invalid_time))

valid = df.filter(
    ~invalid("haber_id") &
    F.col("timestamp").isNotNull()
)

valid_count = valid.count()

clean = valid.dropDuplicates(["haber_id"])

clean_count = clean.count()
duplicates = valid_count - clean_count

results.append(("silinen_gecersiz_kayit", total - valid_count))
results.append(("silinen_tekrar", duplicates))
results.append(("temiz_kayit", clean_count))

for field in ["kaynak", "kategori"]:
    clean = clean.withColumn(
        field,
        F.when(invalid(field), "bilinmiyor")
        .otherwise(F.trim(F.col(field)))
    )

quality_rate = clean_count / total * 100 if total else 0

results.append(("korunan_kayit_yuzdesi", round(quality_rate, 4)))

print("\n===== Z10 VERI KALITESI SONUCLARI =====")

for name, value in results:
    print(f"{name}: {value}")

with open("/tmp/z10_kalite.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["olcut", "sonuc"])
    writer.writerows(results)

df.unpersist()
spark.stop()