import json
import time
import math
import statistics
import csv
from pathlib import Path
from pymongo import MongoClient, DESCENDING

root = Path(__file__).resolve().parents[1]

client = MongoClient(
    "mongodb://localhost:27017/",
    serverSelectionTimeoutMS=10000
)

client.admin.command("ping")

print("MongoDB baglantisi basarili")
print("MongoDB surumu:", client.server_info()["version"])

db = client["haber_analitigi"]
collection = db["kategori_ozetleri_z6"]

with open(
    root / "kanit/z6_sonuclar.json",
    encoding="utf-8"
) as f:
    records = json.load(f)

for record in records:
    collection.replace_one(
        {"_id": record["_id"]},
        record,
        upsert=True
    )

collection.create_index([
    ("haber_sayisi", DESCENDING)
])

print("\n===== SERVIS DEPOSU =====")
print("Belge sayisi:", collection.count_documents({}))

print("\n===== EKONOMI KATEGORISI =====")
print(collection.find_one({"_id": "ekonomi"}))

print("\n===== EN YOGUN 3 KATEGORI =====")

for doc in collection.find().sort(
    "haber_sayisi", DESCENDING
).limit(3):
    print(doc["kategori"], doc["haber_sayisi"])

queries = {
    "kategori_sorgusu": lambda: collection.find_one(
        {"_id": "ekonomi"}
    ),
    "en_yogun_3_kategori": lambda: list(
        collection.find().sort(
            "haber_sayisi", DESCENDING
        ).limit(3)
    ),
    "tum_kategoriler": lambda: list(
        collection.find()
    )
}

results = []

print("\n===== PERFORMANS OLCUMU =====")

for name, query in queries.items():

    for _ in range(10):
        query()

    times = []

    for _ in range(200):
        start = time.perf_counter()
        query()
        elapsed = (time.perf_counter() - start) * 1000
        times.append(elapsed)

    ordered = sorted(times)
    p99 = ordered[math.ceil(0.99 * len(ordered)) - 1]
    avg = statistics.mean(times)

    status = "BASARILI" if p99 <= 200 else "BASARISIZ"

    results.append([
        name, 200, round(avg, 4),
        round(p99, 4), 200, status
    ])

    print(
        f"{name}: "
        f"ortalama={avg:.4f} ms, "
        f"p99={p99:.4f} ms, "
        f"hedef=200 ms, {status}"
    )

with open(
    root / "kanit/z6_mongodb_olcumler.csv",
    "w", newline="", encoding="utf-8"
) as f:
    writer = csv.writer(f)
    writer.writerow([
        "sorgu", "tekrar", "ortalama_ms",
        "p99_ms", "hedef_ms", "durum"
    ])
    writer.writerows(results)

client.close()

print("\nZ6 DENEYI TAMAMLANDI")