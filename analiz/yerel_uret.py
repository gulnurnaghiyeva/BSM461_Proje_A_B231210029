"""Kitin toplu üreticisini yerel JSONL dosyalarına yönlendirir (S3 kullanılmaz)."""
import argparse
import random
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

p = argparse.ArgumentParser()
p.add_argument("repo", type=Path)
p.add_argument("dizin", type=Path)
p.add_argument("--adet", type=int, default=3000000)
args = p.parse_args()
sys.path.insert(0, str(args.repo.resolve() / "araclar"))
import uretici

class Disk:
    def get_paginator(self, name):
        return self
    def paginate(self, **kwargs):
        return []
    def put_object(self, Bucket, Key, Body):
        path = args.dizin / Bucket / Key
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(Body)

class SabitTarih(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2026, 12, 11, tzinfo=timezone.utc)

if (args.dizin / "ham").exists():
    sys.exit("Yeni bir çıktı dizini seçin.")
uretici.s3 = Disk
uretici.datetime = SabitTarih
kod = "B231210029"
r = random.Random(uretici.tohum(kod))
ayar = SimpleNamespace(grup=kod, sablon="haber", gun=14, toplu=args.adet,
                       kirli_orani=0.002, tekrar_orani=0.002, ekle=False)
uretici.toplu(ayar, uretici.uretec("haber", r, kod), r)
