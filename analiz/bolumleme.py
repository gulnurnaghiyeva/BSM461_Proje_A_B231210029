"""Sekiz bölümde CRC32 ile anahtar karşılaştırması. Simülasyon; broker sayacı değildir."""
from collections import Counter
import csv,json,sys,zlib
from pathlib import Path
alanlar=["kaynak","kategori","haber_id"]
bolumler={k:[0]*8 for k in alanlar}
adetler={k:Counter() for k in alanlar}
for p in Path(sys.argv[1]).rglob("*.jsonl"):
    with p.open() as f:
        for line in f:
            row=json.loads(line)
            for k in alanlar:
                key=row.get(k) or "bilinmiyor"
                # Kit ardışık haber ID'leri üretir; adayların en büyük payı tam veri üzerinden hesaplanır.
                adetler[k][key]+=1
                bolumler[k][zlib.crc32(key.encode())%8]+=1
with open(sys.argv[2],"w",newline="") as f:
    w=csv.writer(f);w.writerow(["anahtar","en_buyuk_pay","max_ortalama",*[f"p{i}" for i in range(8)]])
    for k,parcalar in bolumler.items():
        w.writerow([k,max(adetler[k].values())/sum(parcalar),max(parcalar)*8/sum(parcalar),*parcalar])
