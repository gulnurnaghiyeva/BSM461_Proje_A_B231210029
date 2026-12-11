"""Z2, Z4 ve Z5. Varsayılan girdi ve çıktı adresleri Docker kitinin S3 kovalarıdır."""
import argparse
import csv
import time
from contextlib import redirect_stdout
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window

p = argparse.ArgumentParser()
p.add_argument("--ham", default="s3a://ham")
p.add_argument("--cikti", default="s3a://islenmis")
p.add_argument("--kanit", default="kanit/batch-s3")
a = p.parse_args()
out = Path(a.kanit)
out.mkdir(parents=True, exist_ok=True)
spark = SparkSession.builder.appName("BSM461-Haber-Batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
for k, v in {"session.timeZone":"Europe/Istanbul", "shuffle.partitions":"8",
             "adaptive.enabled":"false", "autoBroadcastJoinThreshold":"-1"}.items():
    spark.conf.set("spark.sql."+k, v)

def csv_yaz(ad, rows):
    with (out/ad).open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

olcum = []
def kaydet(ad, birim, deger, tekrar=1):
    olcum.append(dict(olcut=ad, birim=birim, sonuc=deger, tekrar=tekrar))
    csv_yaz("olcumler.csv", olcum)

def boyut(yol, uzanti):
    path = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(path, True)
    sizes = []
    while it.hasNext():
        obj = it.next()
        if obj.getPath().getName().endswith(uzanti):
            sizes.append(obj.getLen())
    return len(sizes), sum(sizes)

def plan(ad, df):
    with (out/ad).open("w") as f, redirect_stdout(f):
        df.explain(mode="formatted")

schema = "olay_zamani string, haber_id string, kaynak string, kategori string, baslik string, metin string"
rawpath = a.ham+"/haber"
raw = spark.read.schema(schema).option("recursiveFileLookup","true").json(rawpath)
dim = spark.read.option("header","true").csv(a.ham+"/boyut/haber/kaynaklar.csv")
kaydet("ham_satir","kayıt",raw.count())
formats = {"json":raw}
for codec in ("snappy","zstd","gzip"):
    yol = a.cikti+"/bicim_haber/"+codec
    raw.write.mode("overwrite").option("compression",codec).parquet(yol)
    formats[codec] = spark.read.parquet(yol)
for idx in range(3):
    names = list(formats)
    for ad in names[idx:]+names[:idx]:
        q = formats[ad].where(F.col("kategori")=="ekonomi").groupBy("kaynak").count()
        start=time.perf_counter()
        result=q.collect()
        kaydet("okuma_"+ad,"s",time.perf_counter()-start,idx+1)
        if idx==0:
            kaydet("ekonomi_"+ad,"kayıt",sum(r["count"] for r in result))
            plan("explain-okuma-"+ad+".txt",q)
for ad in formats:
    n, b = boyut(rawpath if ad=="json" else a.cikti+"/bicim_haber/"+ad,
                 ".jsonl" if ad=="json" else ".parquet")
    kaydet("dosya_"+ad,"dosya",n)
    kaydet("boyut_"+ad,"bayt",b)
temiz = (raw.withColumn("olay_zamani",F.to_timestamp("olay_zamani"))
         .dropna(subset=["haber_id","olay_zamani"]).dropDuplicates(["haber_id"])
         .fillna({"kaynak":"bilinmiyor","kategori":"bilinmiyor"})
         .withColumn("tarih",F.to_date("olay_zamani")))
# Kit birebir aynı satırı tekrar gönderir. Tarih bölümünü yeniden üretirken olay zamanı kullanılır.
cleanpath=a.cikti+"/haber"
temiz.repartition("tarih").write.partitionBy("tarih").mode("overwrite").parquet(cleanpath)
clean=spark.read.parquet(cleanpath)
n,b=boyut(cleanpath,".parquet")
kaydet("temiz_dosya","dosya",n)
kaydet("temiz_boyut","bayt",b)
kaydet("temiz_satir","kayıt",clean.count())
b1=clean.withColumn("saat",F.hour("olay_zamani")).groupBy("tarih","saat","kategori").count()
def b2_query(strateji):
    joined=clean.hint("merge").join(dim.hint("merge"), "kaynak","left") if strateji=="merge" else clean.join(F.broadcast(dim),"kaynak","left")
    counts=joined.groupBy("kaynak","tur","sehir","kategori").count()
    return counts.withColumn("pay",F.col("count")/F.sum("count").over(Window.partitionBy("kaynak")))
referans=None
for i in range(3):
    for ad in (("merge","broadcast") if i%2==0 else ("broadcast","merge")):
        df=b2_query(ad)
        start=time.perf_counter()
        rows=df.collect()
        kaydet("join_"+ad,"s",time.perf_counter()-start,i+1)
        kontrol={(r.kaynak,r.kategori):r["count"] for r in rows}
        if referans is None: referans=kontrol
        assert kontrol==referans
        if i==0: plan("explain-"+ad+".txt",df)
for ad,df in [("b1",b1),("b2",b2_query("broadcast"))]:
    df.write.mode("overwrite").parquet(a.cikti+"/sonuclar/batch/"+ad)
    csv_yaz(ad+".csv",[r.asDict() for r in df.collect()])
spark.stop()
