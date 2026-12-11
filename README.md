# BSM461 - Büyük Veriye Giriş Dönem Projesi

## Proje Bilgileri

- **Üniversite:** Sakarya Üniversitesi
- **Bölüm:** Bilgisayar Mühendisliği
- **Dönem:** 2026-2027 Güz
- **Öğretim Üyesi:** Dr. Öğr. Üyesi Sümeyye Kaynak
- **Grup Kodu:** B231210029

## Grup Üyeleri

| Öğrenci Numarası | Ad Soyad |
|---|---|
| B231210029 | Zeynep Baran |
| B231210573 | Fatima Najafzade |
| B231210584 | Gulnur Naghiyeva |

## Proje Konusu

Şablon 4 — Metin / Haber Akışı Analitiği

## Projenin Amacı

Türkçe haber verilerinin toplanması, depolanması,
gerçek zamanlı ve toplu olarak işlenmesi, aranması
ve analiz edilmesini sağlayan uçtan uca bir büyük
veri sistemi geliştirmek.

Proje kapsamında gündem konularının takip edilmesi,
haber kaynaklarının karşılaştırılması ve konuların
zaman içerisindeki değişiminin analiz edilmesi
amaçlanmaktadır.

Sistem mimarisine ilişkin kararlar deneyler ve
performans ölçümleriyle gerekçelendirilecektir.

## Kullanılması Planlanan Teknolojiler

- Python
- Docker
- Apache Kafka
- Apache Spark
- Spark Structured Streaming
- Apache Parquet
- S3 / SeaweedFS
- Delta Lake
- Elasticsearch
- Kibana (isteğe bağlı)
- MongoDB

## Kurulum ve Çalıştırma

Docker Desktop/Compose, Python 3 ve yeterli bellek gerekir. Komutları depo kökünde çalıştırın. Windows PowerShell için:

```powershell
docker compose up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec araclar python araclar/senaryo.py --grup B231210029 --sablon haber
# Yalnızca ortak ham veri henüz yoksa:
docker compose exec araclar python araclar/uretici.py --grup B231210029 --sablon haber --toplu 3000000 --gun 14
```

### Toplu iş ve akış

Toplu işin yerel ölçümleri ve S3 üzerinde çalıştırma komutları [OKU.md](OKU.md) dosyasındadır. Akış, watermark ve Kafka kırılma deneyleri [Fatima'nın raporunda](rapor/fatima_bolumleri.md) açıklanmıştır. Yerel disk ve S3 ölçümleri ayrı değerlendirilmelidir.

### Z10, Z7, Z9 ve Z6

```powershell
python -m pip install matplotlib pymongo
docker compose exec spark spark-submit --master "local[2]" --conf spark.sql.shuffle.partitions=64 is/z10_veri_kalitesi.py
docker compose cp spark:/tmp/z10_kalite.csv kanit/z10_kalite.csv
python analiz/z10_grafikler.py
docker compose exec spark spark-submit --master "local[2]" --conf spark.sql.shuffle.partitions=64 is/z7_delta.py
docker compose --profile arama up -d
docker compose exec spark spark-submit --master "local[2]" --conf spark.sql.shuffle.partitions=16 is/z9_elasticsearch.py 2>&1 | Tee-Object -FilePath kanit/z9_ozel_analyzer.txt
docker compose --profile servis up -d
docker compose exec spark spark-submit --master "local[2]" is/z6_sonuc_aktar.py
docker compose cp spark:/tmp/z6_sonuclar.json kanit/z6_sonuclar.json
python analiz/z6_mongodb.py
```

Elasticsearch bağlantısı Docker Desktop üzerindeki host.docker.internal adresini kullanır. MongoDB yerel 27017 portundan erişilir. Z9 kendi deney indeksini silip yeniden oluşturur; Z7 kendi Delta önekine overwrite yazar. Yeniden çalıştırmada Delta sürüm numaraları artabilir.

### Z7/Z11 kesinti deneyi

Her biçim için ayrı ayrı hazırlama, yazma ve kontrol adımlarını çalıştırın. Yazma sırasında YAZMA BASLIYOR mesajından sonra işlem bitmeden Ctrl+C ile kesin; ardından kontrol edin. Deney yalnızca z7_deney_ öneklerini kullanır.

```powershell
docker compose exec spark spark-submit --master "local[2]" is/z7_kirilma.py --format delta --asama hazirla
docker compose exec spark spark-submit --master "local[2]" is/z7_kirilma.py --format delta --asama yaz
docker compose exec spark spark-submit --master "local[2]" is/z7_kirilma.py --format delta --asama kontrol
```

Aynı üç komutu parquet biçimiyle tekrarlayın. İlk deney sentetik range satırlarıyla yapılmıştır. Grup haber verisiyle tekrar için aynı üç komuta `--veri haber` ekleyin. Delta kontrol çıktısını `kanit/z7_haber_delta.txt`, Parquet kontrol çıktısını `kanit/z7_haber_parquet.txt` dosyasına kaydedin. Her iki haber deneyinde de 10.000 orijinal satır okunmuştur; kesintinin yazma aşaması doğrulanmamıştır. Ayrıntılar ve kanıtlar [Gulnur'un raporunda](rapor/gulnur_bolumleri.md) yer alır. Sonuçlar yerel deneylere aittir; üretim garantisi değildir.

### Yapay zekâ kullanımı

ChatGPT kod taslakları, hata giderme, rapor düzenleme ve GitHub incelemesi için kullanılmıştır. Gulnur kendi ortamında deneyleri çalıştırmış ve ölçüm çıktılarını kaydetmiştir. Diğer üyelerin kullanım beyanları ve ortak katkı onayı final raporunda ekip tarafından doğrulanmalıdır.

## Başlangıç Kiti

[BSM461 Proje Kiti](https://github.com/sumeyyekaynak/bsm461-proje-kit)
