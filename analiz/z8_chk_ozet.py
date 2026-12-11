import csv, json, re
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("z8-chk-ozet").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

uret_txt = open("kanit/uretici_chk.log", encoding="utf-8").read()
m = re.search(r"toplam\s+([\d\.]+)\s+olay", uret_txt)
gonderilen = int(m.group(1).replace(".", "")) if m else 0

kafka_toplam = 0
for line in open("kanit/offsets_chk.txt", encoding="utf-8"):
    parts = line.strip().split(":")
    if len(parts) == 3 and parts[2].isdigit():
        kafka_toplam += int(parts[2])

def oku_progress(yol):
    batches, giren, dusen = [], 0, 0
    try:
        for line in open(yol, encoding="utf-8"):
            d = json.loads(line)
            if d.get("sorgu") == "A1_kaynak":
                batches.append(d.get("batchId"))
                giren += d.get("numInputRows", 0)
                dusen += d.get("droppedByWatermark", 0)
    except FileNotFoundError:
        pass
    return batches, giren, dusen

b1, g1, d1 = oku_progress("kanit/akis_progress_chk_run1.jsonl")
b_all, g_all, d_all = oku_progress("kanit/akis_progress_chk.jsonl")
b2 = b_all[len(b1):]
g2 = g_all - g1
d2 = d_all - d1

yol_a1 = "s3a://islenmis/sonuclar/stream_chk/a1/"
try:
    df_a1 = spark.read.parquet(yol_a1)
    s3_toplam_satir = df_a1.count()
    s3_tekil_anahtar = df_a1.select("pencere_bas", "kaynak").distinct().count()
    s3_mukerrer = s3_toplam_satir - s3_tekil_anahtar
    s3_kapali_adet = df_a1.agg(F.sum("adet")).collect()[0][0] or 0
    s3_pencere = df_a1.select("pencere_bas").distinct().count()
except Exception:
    s3_toplam_satir = s3_tekil_anahtar = s3_mukerrer = s3_kapali_adet = s3_pencere = 0

kacirilan = kafka_toplam - g_all

print("\n=== Z8 CHECKPOINT KURTARMA (YENIDEN BASLATMA) SONUCLARI ===")
print(f"Uretici gonderilen          : {gonderilen:,}")
print(f"Kafka toplam mesaj          : {kafka_toplam:,} (tekrar farki: +{kafka_toplam - gonderilen})")
print(f"Kosu 1 (cokme oncesi)       : batch={b1} | okunan={g1:,} | drop_wm={d1}")
print(f"Kosu 2 (checkpoint sonrasi) : batch={b2} | okunan={g2:,} | drop_wm={d2}")
print(f"Toplam Spark okunan (1+2)   : {g_all:,} | Kafka farki: {kacirilan} (0 = sifir kayip / sifir tekrar okuma)")
print(f"S3 A1 kapali pencereler     : {s3_kapali_adet:,} olay ({s3_pencere} pencere)")
print(f"S3 A1 satir / mukerrer      : {s3_toplam_satir} satir, {s3_mukerrer} mukerrer (pencere_bas, kaynak)")

satirlar = [
    ("Z8_CHK", "gonderilen", gonderilen, "olay", "130s hiz=50/s"),
    ("Z8_CHK", "kafka_toplam", kafka_toplam, "mesaj", f"tekrar=+{kafka_toplam - gonderilen}"),
    ("Z8_CHK", "kosu1_okunan", g1, "satir", f"batches={b1}"),
    ("Z8_CHK", "kosu2_okunan", g2, "satir", f"batches={b2}"),
    ("Z8_CHK", "toplam_okunan", g_all, "satir", f"kafka_farki={kacirilan}"),
    ("Z8_CHK", "s3_kapali_adet", s3_kapali_adet, "olay", f"{s3_pencere} pencere"),
    ("Z8_CHK", "s3_mukerrer_satir", s3_mukerrer, "satir", "pencere_bas+kaynak tekillik"),
]
with open("kanit/olcumler_z8_checkpoint.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["bilesen", "olcum", "deger", "birim", "notlar"])
    w.writerows(satirlar)
print("Kaydedildi: kanit/olcumler_z8_checkpoint.csv")
spark.stop()
