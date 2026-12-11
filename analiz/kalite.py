"""Kit JSONL dosyalarındaki eksik alan, null ve yinelenen haber kimliklerini sayar."""
import argparse
import csv
import json
from pathlib import Path
from collections import Counter

p=argparse.ArgumentParser()
p.add_argument("dizin",type=Path)
p.add_argument("csv",type=Path)
a=p.parse_args()
fields={"haber_id","olay_zamani","kaynak","kategori","baslik","metin"}
seen=set()
c=Counter()
for file in sorted(a.dizin.rglob("*.jsonl")):
    with file.open(encoding="utf-8") as f:
        for line in f:
            row=json.loads(line)
            c["satir"]+=1
            missing=fields-row.keys()
            blank={k for k in fields & row.keys() if row[k] is None or row[k]==""}
            key=row.get("haber_id")
            duplicate=bool(key and key in seen)
            if key: seen.add(key)
            c["eksik_alanli"]+=bool(missing)
            c["bos_degerli"]+=bool(blank)
            c["tekrar_id_fazlasi"]+=duplicate
            c["etkilenen_satir"]+=bool(missing or blank or duplicate)
            for k in missing|blank: c["gecersiz_"+k]+=1
with a.csv.open("w",newline="",encoding="utf-8") as f:
    w=csv.writer(f); w.writerow(["olcut","birim","sonuc"]);w.writerows((k,"kayıt",v) for k,v in c.items())
