import csv, json, re
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("z8-wm-ozet").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

satirlar = []
print("\n=== Z8 WATERMARK DENEY SONUCLARI (pencere=60s, watermark=60s, hiz=50/s, sure=150s) ===")
for etiket, aciklama in [
    ("wm_kart", "Kart orani (%1 gec, max 2dk)"),
    ("wm_30", "%30 gec (--gec-orani 0.3, max 2dk)"),
]:
    uret_txt = open(f"kanit/uretici_{etiket}.log", encoding="utf-8").read()
    m = re.search(r"toplam\s+([\d\.]+)\s+olay", uret_txt)
    gonderilen = int(m.group(1).replace(".", "")) if m else 0

    kafka_toplam = 0
    for line in open(f"kanit/offsets_{etiket}.txt", encoding="utf-8"):
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            kafka_toplam += int(parts[2])
    tekrar_farki = kafka_toplam - gonderilen

    giren = dusen = 0
    son_state = []
    for line in open(f"kanit/akis_progress_{etiket}.jsonl", encoding="utf-8"):
        d = json.loads(line)
        if d.get("sorgu") == "A1_kaynak":
            giren += d.get("numInputRows", 0)
            dusen += d.get("droppedByWatermark", 0)
            son_state = d.get("stateRows", [])

    yol_a1 = f"s3a://islenmis/sonuclar/stream_{etiket}/a1/"
    yol_a2 = f"s3a://islenmis/sonuclar/stream_{etiket}/a2/"
    try:
        df_a1 = spark.read.parquet(yol_a1)
        s3_kapali_adet = df_a1.agg(F.sum("adet")).collect()[0][0] or 0
        kapali_pencere = df_a1.select("pencere_bas").distinct().count()
    except Exception:
        s3_kapali_adet = 0
        kapali_pencere = 0

    try:
        df_a2 = spark.read.parquet(yol_a2)
        s3_a2_adet = df_a2.agg(F.sum("adet")).collect()[0][0] or 0
        anomali_sayisi = df_a2.filter(F.col("anomali_mi") == True).count()
    except Exception:
        s3_a2_adet = 0
        anomali_sayisi = 0

    dusme_orani = (dusen / giren * 100) if giren else 0.0
    print(f"\n[{etiket}] {aciklama}")
    print(f"  Uretici gonderilen    : {gonderilen:,}")
    print(f"  Kafka toplam mesaj    : {kafka_toplam:,} (tekrar farki: +{tekrar_farki})")
    print(f"  Spark'a giren (A1)    : {giren:,}")
    print(f"  Watermark dusurulen   : {dusen:,} (%{dusme_orani:.2f})")
    print(f"  S3 A1 kapali pencere  : {s3_kapali_adet:,} olay ({kapali_pencere} pencere)")
    print(f"  S3 A2 kapali pencere  : {s3_a2_adet:,} olay (anomali: {anomali_sayisi})")
    print(f"  Son state satirlari   : {son_state}")

    satirlar.extend([
        ("Z8", f"{etiket}_gonderilen", gonderilen, "olay", aciklama),
        ("Z8", f"{etiket}_kafka_toplam", kafka_toplam, "mesaj", f"tekrar farki=+{tekrar_farki}"),
        ("Z8", f"{etiket}_spark_giren", giren, "satir", "A1_kaynak toplam girdi"),
        ("Z8", f"{etiket}_wm_dusurulen", dusen, "satir", f"%{dusme_orani:.2f} dusme orani"),
        ("Z8", f"{etiket}_s3_kapali_adet", s3_kapali_adet, "olay", f"{kapali_pencere} kapali pencere"),
    ])

with open("kanit/olcumler_z8_watermark.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["bilesen", "olcum", "deger", "birim", "notlar"])
    w.writerows(satirlar)
print("\nKaydedildi: kanit/olcumler_z8_watermark.csv")
spark.stop()
