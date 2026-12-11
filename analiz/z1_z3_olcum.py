import csv
import os
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("fatima-z1-z3-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Senaryo karti (B231210029 - haber)
R_ORT = 20          # olay/s
K_TEPE = 4          # tepe carpani
D_SAKLAMA = 30      # gun

SEMA = "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING"

print("\n=== 1. Z1: HAM JSON BAYT VE OLCEK OLCUMU ===")
ham_satir = spark.read.option("recursiveFileLookup", "true").text("s3a://ham/haber")
ham_satir = ham_satir.withColumn("bayt", F.octet_length("value"))

bayt_ozet = ham_satir.agg(
    F.count("*").alias("satir_sayisi"),
    F.sum("bayt").alias("toplam_bayt"),
    F.avg("bayt").alias("ort_bayt"),
    F.min("bayt").alias("min_bayt"),
    F.max("bayt").alias("max_bayt"),
    F.expr("percentile_approx(bayt, 0.5)").alias("p50_bayt"),
    F.expr("percentile_approx(bayt, 0.99)").alias("p99_bayt"),
).collect()[0]

satir_sayisi = bayt_ozet["satir_sayisi"]
ort_bayt = float(bayt_ozet["ort_bayt"])
toplam_ham_mb = bayt_ozet["toplam_bayt"] / (1024 * 1024)

gunluk_olay = R_ORT * 86400
tepe_hiz = R_ORT * K_TEPE
ham_gunluk_gb = (gunluk_olay * ort_bayt) / 1e9
ham_saklama_gb = ham_gunluk_gb * D_SAKLAMA

print(f"Olculen ham satir: {satir_sayisi:,}")
print(f"Toplam ham boyut (3M ornek): {toplam_ham_mb:.2f} MB")
print(f"Olay basina UTF-8 bayt -> ort: {ort_bayt:.2f} B | min: {bayt_ozet['min_bayt']} B | p50: {bayt_ozet['p50_bayt']} B | p99: {bayt_ozet['p99_bayt']} B | max: {bayt_ozet['max_bayt']} B")
print(f"Gunluk olay (r*86400): {gunluk_olay:,} olay/gun")
print(f"Tepe hiz (r*k): {tepe_hiz} olay/s")
print(f"Ham gunluk hacim: {ham_gunluk_gb:.4f} GB/gun")
print(f"Ham 30 gun saklama: {ham_saklama_gb:.4f} GB")
print(f"10x  -> {R_ORT*10} ort / {tepe_hiz*10} tepe olay/s | gunluk {ham_gunluk_gb*10:.2f} GB | 30 gun {ham_saklama_gb*10:.2f} GB")
print(f"100x -> {R_ORT*100} ort / {tepe_hiz*100} tepe olay/s | gunluk {ham_gunluk_gb*100:.2f} GB | 30 gun {ham_saklama_gb*100:.2f} GB")

print("\n=== 2. VERI KALITESI VE TEKRARLI HABER_ID (Z3) ===")
df = (ham_satir.select(F.from_json("value", SEMA).alias("o"))
      .select("o.*")
      .withColumn("ts", F.to_timestamp("olay_zamani")))

eksik_id = df.filter(F.col("haber_id").isNull() | (F.trim("haber_id") == "")).count()
gecersiz_ts = df.filter(F.col("ts").isNull()).count()
eksik_kaynak = df.filter(F.col("kaynak").isNull() | (F.trim("kaynak") == "")).count()
eksik_kat = df.filter(F.col("kategori").isNull() | (F.trim("kategori") == "")).count()

gecerli = (df.filter(F.col("haber_id").isNotNull() & (F.trim("haber_id") != "") & F.col("ts").isNotNull())
           .withColumn("kaynak", F.when(F.col("kaynak").isNull() | (F.trim("kaynak") == ""), F.lit("bilinmiyor")).otherwise(F.col("kaynak")))
           .withColumn("kategori", F.when(F.col("kategori").isNull() | (F.trim("kategori") == ""), F.lit("bilinmiyor")).otherwise(F.col("kategori")))
           .cache())

gecerli_sayisi = gecerli.count()
benzersiz_id = gecerli.select("haber_id").distinct().count()
tekrar_sayisi = gecerli_sayisi - benzersiz_id
tekrar_orani = (tekrar_sayisi / gecerli_sayisi) * 100 if gecerli_sayisi else 0.0

print(f"Eksik haber_id: {eksik_id:,} | Gecersiz zaman: {gecersiz_ts:,} | Eksik kaynak: {eksik_kaynak:,} | Eksik kategori: {eksik_kat:,}")
print(f"Gecerli kayit: {gecerli_sayisi:,} | Benzersiz haber_id: {benzersiz_id:,} | Tekrar: {tekrar_sayisi:,} (%{tekrar_orani:.3f})")

tekil = gecerli.dropDuplicates(["haber_id"]).cache()
top_kaynak_once = gecerli.groupBy("kaynak").count().orderBy(F.desc("count")).first()
top_kaynak_sonra = tekil.groupBy("kaynak").count().orderBy(F.desc("count")).first()
print(f"En sik kaynak tekillestirme ONCE:  {top_kaynak_once['kaynak']} = {top_kaynak_once['count']:,}")
print(f"En sik kaynak tekillestirme SONRA: {top_kaynak_sonra['kaynak']} = {top_kaynak_sonra['count']:,} (fark: {top_kaynak_once['count'] - top_kaynak_sonra['count']:,})")

print("\n=== 3. Z3: BOLUM ANAHTARI VE SICAK NOKTA OLCUMU (8 BOLUM) ===")
aday_df = (tekil
           .withColumn("kaynak_tuz4", F.concat(F.col("kaynak"), F.lit("_"), F.pmod(F.hash("haber_id"), F.lit(4))))
           .withColumn("kaynak_tuz8", F.concat(F.col("kaynak"), F.lit("_"), F.pmod(F.hash("haber_id"), F.lit(8)))))

olcumler = [
    ("Z1", "olculen_ham_satir", satir_sayisi, "satir", "3M 14 gunluk B231210029 verisi"),
    ("Z1", "ortalama_olay_bayt", round(ort_bayt, 2), "byte", f"min={bayt_ozet['min_bayt']}, p50={bayt_ozet['p50_bayt']}, p99={bayt_ozet['p99_bayt']}, max={bayt_ozet['max_bayt']}"),
    ("Z1", "gunluk_olay", gunluk_olay, "olay/gun", "20 olay/s * 86400"),
    ("Z1", "tepe_hiz", tepe_hiz, "olay/s", "20 olay/s * 4"),
    ("Z1", "ham_gunluk_hacim", round(ham_gunluk_gb, 4), "GB/gun", "r*b*86400/1e9"),
    ("Z1", "ham_30gun_saklama", round(ham_saklama_gb, 4), "GB", "30 gun ham JSON"),
    ("Z3", "gecerli_kayit_once", gecerli_sayisi, "satir", "tekillestirme oncesi"),
    ("Z3", "benzersiz_haber_id", benzersiz_id, "satir", "tekillestirme sonrasi"),
    ("Z3", "tekrar_haber_id", tekrar_sayisi, "satir", f"%{tekrar_orani:.3f} tekrar orani"),
]

toplam_tekil = tekil.count()
for kolon in ["kaynak", "kategori", "haber_id", "kaynak_tuz4", "kaynak_tuz8"]:
    en_buyuk = aday_df.groupBy(kolon).count().orderBy(F.desc("count")).first()
    pay = (en_buyuk["count"] / toplam_tekil) * 100
    farkli = aday_df.select(kolon).distinct().count()

    bolumler = (aday_df.withColumn("bolum", F.pmod(F.hash(kolon), F.lit(8)))
                .groupBy("bolum").count().collect())
    sayilar = {r["bolum"]: r["count"] for r in bolumler}
    dizi = [sayilar.get(i, 0) for i in range(8)]
    ort = toplam_tekil / 8.0
    max_ort = max(dizi) / ort

    print(f"\nAday: {kolon} (farkli deger: {farkli:,})")
    print(f"  En buyuk anahtar: {en_buyuk[kolon]} -> {en_buyuk['count']:,} (%{pay:.2f})")
    print(f"  8 bolum dagilimi: {dizi}")
    print(f"  Max / Ortalama: {max_ort:.3f}x (min={min(dizi):,}, max={max(dizi):,}, ort={ort:,.1f})")

    olcumler.append(("Z3", f"anahtar_{kolon}_en_buyuk_pay", round(pay, 2), "%", f"en sik={en_buyuk[kolon]}"))
    olcumler.append(("Z3", f"anahtar_{kolon}_8bolum_max_ort", round(max_ort, 3), "oran", f"8 bolum={dizi}"))

print("\n=== ILK 5 KAYNAK VE KATEGORI PAYLARI (A2 ESIK TABANI) ===")
tekil.groupBy("kaynak").count().withColumn("pay_yuzde", F.round(F.col("count") * 100 / toplam_tekil, 2)).orderBy(F.desc("count")).show(10, truncate=False)
tekil.groupBy("kategori").count().withColumn("pay_yuzde", F.round(F.col("count") * 100 / toplam_tekil, 2)).orderBy(F.desc("count")).show(10, truncate=False)

print("\n=== EK A ORNEK KAYIT ===")
ham_satir.select("value").show(2, truncate=False)

os.makedirs("kanit", exist_ok=True)
with open("kanit/olcumler_z1_z3.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["bilesen", "olcum", "deger", "birim", "notlar"])
    w.writerows(olcumler)

print("Kaydedildi: kanit/olcumler_z1_z3.csv")
spark.stop()
