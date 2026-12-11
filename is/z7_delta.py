from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

spark = SparkSession.builder \
    .appName("Z7 - Delta Lake") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")

path = "s3a://tablolar/haber_z7"

df = spark.read.json("s3a://ham/haber/")

df = df.withColumn(
    "timestamp", F.to_timestamp("olay_zamani")
)

clean = df.filter(
    F.col("haber_id").isNotNull() &
    (F.trim(F.col("haber_id")) != "") &
    F.col("timestamp").isNotNull()
).dropDuplicates(["haber_id"])

for field in ["kaynak", "kategori"]:
    clean = clean.withColumn(
        field,
        F.when(
            F.col(field).isNull() |
            (F.trim(F.col(field)) == ""),
            "bilinmiyor"
        ).otherwise(F.trim(F.col(field)))
    )

summary = clean.groupBy("kategori").agg(
    F.count("*").alias("haber_sayisi")
)

summary = summary.withColumn(
    "durum", F.lit("ilk_sur um".replace(" ", ""))
)

summary.write.format("delta") \
    .mode("overwrite").save(path)

table = DeltaTable.forPath(spark, path)

v0 = table.history(1).first()["version"]

table.update(
    set={"durum": F.lit("onaylandi")}
)

v1 = table.history(1).first()["version"]

print("\n===== DELTA HISTORY =====")
table.history().select(
    "version", "timestamp", "operation"
).show(truncate=False)

print("\n===== ILK SURUM =====")
spark.read.format("delta") \
    .option("versionAsOf", v0) \
    .load(path).show(30, truncate=False)

print("\n===== GUNCEL SURUM =====")
spark.read.format("delta") \
    .option("versionAsOf", v1) \
    .load(path).show(30, truncate=False)

print(f"Ilk surum: {v0}")
print(f"Guncel surum: {v1}")

spark.stop()