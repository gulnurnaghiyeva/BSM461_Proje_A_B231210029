import argparse
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--format", choices=["delta", "parquet"], required=True)
parser.add_argument("--asama", choices=["hazirla", "yaz", "kontrol"], required=True)
args = parser.parse_args()

spark = SparkSession.builder \
    .appName("Z7-Z11 Kesintili Yazma Deneyi") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

path = f"s3a://tablolar/z7_deney_{args.format}"

if args.asama == "hazirla":
    df = spark.range(10000).withColumn(
        "durum", F.lit("orijinal")
    )

    df.write.format(args.format) \
        .mode("overwrite").save(path)

    print("Baslangic kayit sayisi: 10000")

elif args.asama == "yaz":

    @F.udf("string")
    def yavas_yazma(value):
        time.sleep(0.002)
        return "yeni"

    df = spark.range(1000000).repartition(8)

    df = df.withColumn(
        "durum", yavas_yazma(F.col("id"))
    )

    print("YAZMA BASLIYOR", flush=True)

    df.write.format(args.format) \
        .mode("overwrite").save(path)

    print("YAZMA TAMAMLANDI", flush=True)

else:
    try:
        df = spark.read.format(args.format).load(path)

        print("Okunan kayit sayisi:", df.count())
        df.groupBy("durum").count().show()

    except Exception as e:
        print("OKUMA HATASI:", str(e))

spark.stop()