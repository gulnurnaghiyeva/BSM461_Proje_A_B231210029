"""Yerel deneme kopyasında bir Parquet veri dosyası görünmez olunca sayımı karşılaştırır."""
import argparse
import json
import shutil
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession
p=argparse.ArgumentParser()
p.add_argument("temiz", type=Path)
p.add_argument("kanit", type=Path)
a=p.parse_args()
spark=SparkSession.builder.appName("Haber-Eksik-Parca").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
with tempfile.TemporaryDirectory() as tmp:
    parcalar=sorted(a.temiz.rglob("*.parquet"))
    # Üç büyük bölüm farklı tarihlerden seçilir; sadece deney kopyası değişir.
    secilen=sorted(parcalar,key=lambda x:x.stat().st_size,reverse=True)[:3]
    root=Path(tmp)/"veri"
    for path in secilen:
        target=root/path.relative_to(a.temiz)
        target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(path,target)
    def say():
        spark.catalog.clearCache()
        return spark.read.parquet(root.as_uri()).count()
    once=say()
    test=root/secilen[0].relative_to(a.temiz)
    yedek=Path(tmp)/"saklanan.parquet"
    test.rename(yedek)
    sonra=say()
    yedek.rename(test)
    kurtarma=say()
    assert sonra<once and kurtarma==once
    sonuc={"ortam":"yerel Spark, izole Parquet kopyası","dosya":test.name,"tarih_bolumu":test.parent.name,
           "parca":len(secilen),"kontrol":once,"kesinti":sonra,"geri_yukleme":kurtarma,
           "eksik_satir":once-sonra}
    a.kanit.write_text(json.dumps(sonuc,ensure_ascii=False,indent=2))
spark.stop()
