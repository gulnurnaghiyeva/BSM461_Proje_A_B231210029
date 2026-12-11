from pyspark.sql import SparkSession
import json

spark = SparkSession.builder \
    .appName("Z6 - Servis Sonuclari") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.format("delta").load(
    "s3a://tablolar/haber_z7"
)

records = []

for row in df.collect():
    doc = row.asDict()
    doc["_id"] = doc["kategori"]
    records.append(doc)

with open("/tmp/z6_sonuclar.json", "w", encoding="utf-8") as f:
    json.dump(records, f, ensure_ascii=False, indent=2)

print("Aktarilan kategori sayisi:", len(records))
print("Toplam haber:", sum(r["haber_sayisi"] for r in records))

spark.stop()