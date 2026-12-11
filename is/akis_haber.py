"""
BSM461 Grup B231210029 — Haber Akisi Hatti (Z8)
A1: Pencere bazinda kaynak haber sayisi (en cok yayimlayan kaynak)
A2: Pencere bazinda kategori haber hizi ve anomali esigi
"""
import argparse
import json
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="haberler", help="Kafka konusu")
ap.add_argument("--cikti", default="s3", choices=["konsol", "s3"], help="konsol (update) veya s3 (append parquet)")
ap.add_argument("--pencere-sn", type=int, default=60, help="Tumbling pencere suresi (saniye)")
ap.add_argument("--watermark-sn", type=int, default=60, help="Watermark gecikme suresi (saniye)")
ap.add_argument("--trigger-sn", type=int, default=10, help="Micro-batch tetikleme suresi (saniye)")
ap.add_argument("--etiket", default="varsayilan", help="Deney etiketi (varsayilan ise dogrudan ana yollar kullanilir)")
ap.add_argument("--beklenen-hiz", type=float, default=50.0, help="A2 esik hesabi icin beklenen toplam olay/s")
ap.add_argument("--esik-carpan", type=float, default=1.5, help="A2 olagan disi artis carpani")
ap.add_argument("--sure", type=int, default=0, help="Saniye sonra temiz kapat (0 = Ctrl+C'ye kadar)")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
a = ap.parse_args()

SEMA = "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING"

# 3M gecmis veriden olculen kategori paylari (B231210029)
KATEGORI_PAY = {
    "ekonomi": 0.2507,
    "kültür": 0.1712,
    "spor": 0.0965,
    "dünya": 0.0964,
    "teknoloji": 0.0964,
    "sağlık": 0.0962,
    "eğitim": 0.0962,
    "gündem": 0.0961,
}

spark = SparkSession.builder.appName(f"akis-haber-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "6")

os.makedirs("kanit", exist_ok=True)
progress_yol = f"kanit/akis_progress_{a.etiket}.jsonl"


class IlerlemeKaydedici(StreamingQueryListener):
    def onQueryStarted(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        try:
            d = json.loads(p.json)
        except Exception:
            return
        state_ops = d.get("stateOperators") or []
        dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in state_ops)
        state_rows = [op.get("numRowsTotal", 0) for op in state_ops]
        dropped_list = [op.get("numRowsDroppedByWatermark", 0) for op in state_ops]
        kayit = {
            "sorgu": d.get("name"),
            "batchId": d.get("batchId"),
            "timestamp": d.get("timestamp"),
            "numInputRows": d.get("numInputRows", 0),
            "processedRowsPerSecond": d.get("processedRowsPerSecond", 0),
            "droppedByWatermark": dropped,
            "stateRows": state_rows, "droppedList": dropped_list,
            "eventTime": d.get("eventTime", {}),
            "sinkNumOutputRows": (d.get("sink") or {}).get("numOutputRows", -1),
        }
        with open(progress_yol, "a", encoding="utf-8") as f:
            f.write(json.dumps(kayit, ensure_ascii=False) + "\n")
        if kayit["numInputRows"] > 0 or dropped > 0:
            print(
                f"[{kayit['sorgu']} b={kayit['batchId']}] in={kayit['numInputRows']} "
                f"drop_wm={dropped} state={state_rows} wm={kayit['eventTime'].get('watermark')}"
            )


spark.streams.addListener(IlerlemeKaydedici())

ham = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", a.konu)
    .option("startingOffsets", a.baslangic)
    .option("failOnDataLoss", "false")
    .load()
)

temiz = (
    ham.select(
        F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
        F.col("timestamp").alias("kafka_zamani"),
    )
    .select("o.*", "kafka_zamani")
    .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
    .filter(F.col("haber_id").isNotNull() & (F.trim("haber_id") != "") & F.col("olay_zamani").isNotNull())
    .withColumn("kaynak", F.when(F.col("kaynak").isNull() | (F.trim("kaynak") == ""), F.lit("bilinmiyor")).otherwise(F.col("kaynak")))
    .withColumn("kategori", F.when(F.col("kategori").isNull() | (F.trim("kategori") == ""), F.lit("bilinmiyor")).otherwise(F.col("kategori")))
    .withWatermark("olay_zamani", f"{a.watermark_sn} seconds")
)

# Tekillestirme (ayni haber_id + olay_zamani tekrarlarini watermark penceresi icinde ayikla)
tekil = temiz.dropDuplicates(["haber_id", "olay_zamani"])

pencere_str = f"{a.pencere_sn} seconds"
pencere_dk = a.pencere_sn / 60.0

# A1: Pencere + kaynak bazinda yayin sayisi
a1_df = (
    tekil.groupBy(F.window("olay_zamani", pencere_str).alias("pencere"), F.col("kaynak"))
    .agg(F.count("*").alias("adet"))
    .select(
        F.col("pencere.start").alias("pencere_bas"),
        F.col("pencere.end").alias("pencere_bit"),
        "kaynak",
        "adet",
    )
)

# A2: Pencere + kategori bazinda hiz ve anomali esigi
pay_expr = F.lit(0.0962)
for kat, pay in KATEGORI_PAY.items():
    pay_expr = F.when(F.col("kategori") == kat, F.lit(pay)).otherwise(pay_expr)

esik_expr = F.round(F.lit(a.beklenen_hiz * a.pencere_sn * a.esik_carpan) * pay_expr, 2)

a2_df = (
    tekil.groupBy(F.window("olay_zamani", pencere_str).alias("pencere"), F.col("kategori"))
    .agg(F.count("*").alias("adet"))
    .withColumn("hiz_olay_dk", F.round(F.col("adet") / F.lit(pencere_dk), 2))
    .withColumn("esik_adet", esik_expr)
    .withColumn("anomali_mi", F.col("adet") > F.col("esik_adet"))
    .select(
        F.col("pencere.start").alias("pencere_bas"),
        F.col("pencere.end").alias("pencere_bit"),
        "kategori",
        "adet",
        "hiz_olay_dk",
        "esik_adet",
        "anomali_mi",
    )
)

if a.etiket == "varsayilan":
    yol_a1 = "s3a://islenmis/sonuclar/stream/a1/"
    yol_a2 = "s3a://islenmis/sonuclar/stream/a2/"
    chk_a1 = "s3a://islenmis/_checkpoint/haber/a1/"
    chk_a2 = "s3a://islenmis/_checkpoint/haber/a2/"
else:
    yol_a1 = f"s3a://islenmis/sonuclar/stream_{a.etiket}/a1/"
    yol_a2 = f"s3a://islenmis/sonuclar/stream_{a.etiket}/a2/"
    chk_a1 = f"s3a://islenmis/_checkpoint/haber_{a.etiket}/a1/"
    chk_a2 = f"s3a://islenmis/_checkpoint/haber_{a.etiket}/a2/"

trig = f"{a.trigger_sn} seconds"

if a.cikti == "konsol":
    q1 = (
        a1_df.writeStream.queryName("A1_kaynak")
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 10)
        .trigger(processingTime=trig)
        .start()
    )
    q2 = (
        a2_df.writeStream.queryName("A2_kategori")
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 10)
        .trigger(processingTime=trig)
        .start()
    )
else:
    q1 = (
        a1_df.writeStream.queryName("A1_kaynak")
        .outputMode("append")
        .format("parquet")
        .option("path", yol_a1)
        .option("checkpointLocation", chk_a1)
        .trigger(processingTime=trig)
        .start()
    )
    q2 = (
        a2_df.writeStream.queryName("A2_kategori")
        .outputMode("append")
        .format("parquet")
        .option("path", yol_a2)
        .option("checkpointLocation", chk_a2)
        .trigger(processingTime=trig)
        .start()
    )

print(f"Akis basladi -> konu={a.konu}, cikti={a.cikti}, pencere={a.pencere_sn}s, wm={a.watermark_sn}s, etiket={a.etiket}")
if a.sure > 0:
    q1.awaitTermination(a.sure)
    q1.stop()
    q2.stop()
else:
    spark.streams.awaitAnyTermination()
