import csv, json, os, re

def kafka_toplam(yol):
    t = 0
    if not os.path.exists(yol):
        return 0
    for line in open(yol, encoding="utf-8"):
        p = line.strip().split(":")
        if len(p) == 3 and p[2].isdigit():
            t += int(p[2])
    return t

def uretici_sayisi(yol):
    if not os.path.exists(yol):
        return 0
    txt = open(yol, encoding="utf-8").read()
    m = re.search(r"toplam\s+([\d\.]+)\s+olay", txt)
    return int(m.group(1).replace(".", "")) if m else 0

def spark_okunan(yol):
    giren = dusen = 0
    batches = []
    if not os.path.exists(yol):
        return batches, 0, 0
    for line in open(yol, encoding="utf-8"):
        d = json.loads(line)
        if d.get("sorgu") == "A1_kaynak":
            batches.append(d.get("batchId"))
            giren += d.get("numInputRows", 0)
            dusen += d.get("droppedByWatermark", 0)
    return batches, giren, dusen

meta = {}
if os.path.exists("kanit/z11_meta.json"):
    meta = json.load(open("kanit/z11_meta.json", encoding="utf-8"))

# Z11-A
a_gond = uretici_sayisi("kanit/uretici_z11_a.log")
a_kafka = kafka_toplam("kanit/offsets_z11_a.txt")
a_batches, a_spark, a_drop = spark_okunan("kanit/akis_progress_z11_a.jsonl")
a_kayip_olay = max(0, a_gond - a_kafka)
a_kayip_yuzde = (a_kayip_olay / a_gond * 100) if a_gond else 0.0
a_spark_fark = a_kafka - a_spark

# Z11-B (acks=all ve acks=0)
b_all_gond = uretici_sayisi("kanit/uretici_z11_b_all.log")
b_all_kafka = kafka_toplam("kanit/offsets_z11_b_all.txt")
b_all_kayip = max(0, b_all_gond - b_all_kafka)
b_all_yuzde = (b_all_kayip / b_all_gond * 100) if b_all_gond else 0.0

b_0_gond = uretici_sayisi("kanit/uretici_z11_b_acks0.log")
b_0_kafka = kafka_toplam("kanit/offsets_z11_b_acks0.txt")
b_0_kayip = max(0, b_0_gond - b_0_kafka)
b_0_yuzde = (b_0_kayip / b_0_gond * 100) if b_0_gond else 0.0

print("\n=== Z11 KAFKA KIRILMA DENEYI SONUCLARI ===")
print("\n[Z11-A] Gecici Kesinti (20 sn durdur -> baslat, acks=all, hiz=50/s, sure=100s)")
print(f"  Kafka kesinti suresi      : {meta.get('z11_a_outage_sec', '?')} sn")
print(f"  Kafka toparlanma (MTTR)   : {meta.get('z11_a_mttr_sec', '?')} sn")
print(f"  Spark kesinti davranisi   : {meta.get('z11_a_spark_durum', '?')}")
print(f"  Uretici gonderilen        : {a_gond:,}")
print(f"  Kafka'ya ulasan mesaj     : {a_kafka:,} (net kayip: {a_kayip_olay:,} / %{a_kayip_yuzde:.2f})")
print(f"  Spark okunan (A1)         : {a_spark:,} (batch={len(a_batches)}, drop_wm={a_drop}, kafka_farki={a_spark_fark})")

print("\n[Z11-B] Uzun Kesinti (broker t=12s'de kapanir, uretici flush(10) bitene kadar acilmaz)")
print(f"  acks=all (idempotent=acik): gonderilen={b_all_gond:,} | kafka={b_all_kafka:,} | kayip={b_all_kayip:,} (%{b_all_yuzde:.2f})")
print(f"  acks=0   (idempotent=kap.): gonderilen={b_0_gond:,} | kafka={b_0_kafka:,} | kayip={b_0_kayip:,} (%{b_0_yuzde:.2f})")

satirlar = [
    ("Z11_A", "kesinti_suresi", meta.get("z11_a_outage_sec", 0), "saniye", "docker compose stop kafka"),
    ("Z11_A", "kafka_mttr", meta.get("z11_a_mttr_sec", 0), "saniye", "start -> topic list yaniti"),
    ("Z11_A", "gonderilen", a_gond, "olay", "100s hiz=50/s acks=all"),
    ("Z11_A", "kafka_ulasan", a_kafka, "mesaj", f"net_kayip={a_kayip_olay} (%{a_kayip_yuzde:.2f})"),
    ("Z11_A", "spark_okunan", a_spark, "satir", f"durum={meta.get('z11_a_spark_durum', '?')}, fark={a_spark_fark}, drop_wm={a_drop}"),
    ("Z11_B_ALL", "gonderilen", b_all_gond, "olay", "30s hiz=50/s, t=12s stop, acks=all"),
    ("Z11_B_ALL", "kafka_ulasan", b_all_kafka, "mesaj", f"kayip={b_all_kayip} (%{b_all_yuzde:.2f})"),
    ("Z11_B_0", "gonderilen", b_0_gond, "olay", "30s hiz=50/s, t=12s stop, acks=0"),
    ("Z11_B_0", "kafka_ulasan", b_0_kafka, "mesaj", f"kayip={b_0_kayip} (%{b_0_yuzde:.2f})"),
]

with open("kanit/olcumler_z11_kirilma.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["bilesen", "olcum", "deger", "birim", "notlar"])
    w.writerows(satirlar)

# Tum Fatima olcumlerini tek dosyada birlestir
tum_satirlar = []
for dosya in [
    "kanit/olcumler_z1_z3.csv",
    "kanit/olcumler_z8_watermark.csv",
    "kanit/olcumler_z8_checkpoint.csv",
    "kanit/olcumler_z11_kirilma.csv",
]:
    if os.path.exists(dosya):
        with open(dosya, encoding="utf-8") as f:
            r = list(csv.reader(f))
            tum_satirlar.extend(r[1:])

with open("kanit/olcumler_fatima.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["bilesen", "olcum", "deger", "birim", "notlar"])
    w.writerows(tum_satirlar)

print(f"\nKaydedildi: kanit/olcumler_z11_kirilma.csv ve kanit/olcumler_fatima.csv ({len(tum_satirlar)} satir)")
