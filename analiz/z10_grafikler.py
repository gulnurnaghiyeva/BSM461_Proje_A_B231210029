import csv
from pathlib import Path
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

root = Path(__file__).resolve().parents[1]
kanit = root / "kanit"

with open(kanit / "z10_kalite.csv", encoding="utf-8") as f:
    data = {
        row["olcut"]: float(row["sonuc"])
        for row in csv.DictReader(f)
    }

# Grafik 1: Eksik alanlar
labels = [
    "Haber ID", "Olay zamanı", "Kaynak",
    "Kategori", "Başlık", "Metin"
]

values = [
    data["eksik_haber_id"],
    data["eksik_olay_zamani"],
    data["eksik_kaynak"],
    data["eksik_kategori"],
    data["eksik_baslik"],
    data["eksik_metin"]
]

fig, ax = plt.subplots(figsize=(10, 5))
bars = ax.bar(labels, values, color="#2563eb")

ax.set_title("Alanlara Göre Eksik Veri Sayıları")
ax.set_ylabel("Kayıt sayısı")
ax.set_ylim(0, max(values) * 1.2)
ax.bar_label(bars, fmt="%.0f", padding=4)
ax.grid(axis="y", alpha=0.2)

fig.tight_layout()
fig.savefig(kanit / "z10_eksik_veriler.png", dpi=200)
plt.close(fig)

# Grafik 2: Elenen kayıtların nedenleri
labels = ["Geçersiz kayıt", "Tekrarlanan haber"]
values = [
    data["silinen_gecersiz_kayit"],
    data["silinen_tekrar"]
]

fig, ax = plt.subplots(figsize=(8, 6))

ax.pie(
    values,
    labels=labels,
    autopct="%1.2f%%",
    colors=["#f59e0b", "#2563eb"],
    startangle=90
)

ax.set_title("Elenen Kayıtların Nedenlerine Göre Dağılımı")

fig.tight_layout()
fig.savefig(kanit / "z10_temizleme.png", dpi=200)
plt.close(fig)

print("Z10 grafikleri basariyla olusturuldu.")