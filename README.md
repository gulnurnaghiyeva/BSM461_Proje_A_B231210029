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
- Kibana

## Kurulum ve çalıştırma

Komutları Linux terminalinde, `docker-compose.yml` dosyasının bulunduğu dizinde çalıştırın. Her bilgisayar kendi Docker veri alanını kullanır. Ekipçe aynı haberler üzerinde çalışırken toplu işi ve veriyi kullanan servisleri aynı ortamda başlatın.

### 1. Docker ortamını açın

```bash
docker info
docker compose version
docker compose up -d
docker compose ps
bash dogrula.sh --tam
```

SeaweedFS, yerel S3 hizmetidir. Compose, `araclar/s3.json` dosyasını hizmete salt okunur erişim ayarı olarak bağlar. Haber dosyaları `ham` kovasında, türetilmiş tablolar `islenmis` kovasında tutulur.

### 2. Toplu işin girdisini kontrol edin

Aşağıdaki komut S3'ü yalnızca okur. Ham haber dosyalarının sayısını, boyut tablosunun varlığını ve standart çıktı yollarında mevcut dosya olup olmadığını gösterir.

```bash
docker compose exec -T araclar python - <<'PY'
from araclar.ortak import s3
istemci = s3()
def anahtarlar(kova, onek):
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        for nesne in sayfa.get("Contents", []):
            yield nesne["Key"]
print("Ham JSONL dosyaları:", sum(k.endswith(".jsonl") for k in anahtarlar("ham", "haber/")))
boyut = "boyut/haber/kaynaklar.csv"
print("Kaynak tablosu:", "var" if boyut in anahtarlar("ham", boyut) else "eksik")
for onek in ("bicim_haber/", "haber/", "sonuclar/batch/"):
    print("islenmis/" + onek, "dolu" if next(anahtarlar("islenmis", onek), None) else "boş")
PY
```

14 günlük üretimde beklenen girdi 14 JSONL dosyası ve bir kaynak tablosudur. Girdi hazırsa doğrudan 3. adıma geçin. Yeni, boş bir ortamda girdiyi bir kez üretin:

```bash
docker compose exec -T araclar python araclar/uretici.py --grup B231210029 --sablon haber --toplu 3000000 --gun 14
```

Üretici varsayılan olarak eski ham haberleri değiştirir. Kısmi veya farklı bir veri kümesi görürseniz ekipte kullanılan ortamı kontrol edin.

### 3. Geçmiş haberleri işleyin

```bash
docker compose exec -T spark spark-submit is/haber_toplu.py --cikti s3a://islenmis --kanit kanit/batch-s3
```

İş, seçilen çıktı kökü altındaki `bicim_haber/`, `haber/` ve `sonuclar/batch/b1/`, `b2/` verilerini yeniden yazar. Mevcut ekip çıktıları korunacaksa yeni bir önek ve ayrı kanıt dizini seçin; örneğin `--cikti s3a://islenmis/zeynep-kosu-01 --kanit kanit/batch-s3-01`. Sonraki servislerde aynı öneki kullanın.

| Çıktı | Standart koşudaki konum |
|---|---|
| Temiz haberler | `s3a://islenmis/haber/` |
| Saat ve kategoriye göre yayın sayısı | `kanit/batch-s3/b1.csv` |
| Kaynakların kategori dağılımı | `kanit/batch-s3/b2.csv` |
| Biçim, boyut ve sorgu süreleri | `kanit/batch-s3/olcumler.csv` |
| Spark sorgu planları | `kanit/batch-s3/explain-*.txt` |

Grafikleri üretmek için pandas ve matplotlib kurulu Python ortamında `python3 analiz/grafikler.py kanit/batch-s3` çalıştırın. Yerel diskte yapılan referans deneyinin ölçümleri `kanit/batch-yerel/` altında yer alır. Yeniden üretim ayrıntıları için [toplu analiz notlarına](OKU.md) bakın.

### 4. Canlı haber akışını çalıştırın

Kafka üreticisini ve `is/akis_haber.py` tüketicisini birlikte çalıştıran deneyleri depo kökünden sırayla başlatın:

```bash
bash analiz/deney_z8_watermark.sh
bash analiz/deney_z8_checkpoint.sh
```

İlk deney farklı geç veri oranlarını, ikincisi aynı checkpoint ile yeniden başlatmayı ölçer. Betikler kendi deney konularını ve etiketli çıktılarını yeniden oluşturur. Sonuçlar `kanit/olcumler_z8_watermark.csv` ve `kanit/olcumler_z8_checkpoint.csv` dosyalarına yazılır. Kafka kesinti deneyi ayrıca `bash analiz/deney_z11_kafka_kirilma.sh` ile yürütülür; bu deney ortak Kafka servisini durdurup başlattığı için diğer akışlar tamamlandıktan sonra çalıştırılır.

### 5. Türkçe arama ve servis deposu

```bash
docker compose --profile arama --profile servis up -d
```

Bu komut Elasticsearch ve MongoDB'yi açar. Kitin arama örneğini **ayrı bir deneme ortamında** aşağıdaki komutla çalıştırabilirsiniz. Betik `haberler` indeksini silip kendi örnek verileriyle yeniden oluşturur.

```bash
docker compose exec -T araclar python araclar/arama_ornek.py --sorgu "ihracatımızdan"
```

Bu sürümde grubun temiz haberlerini indeksleme, sonuçları servis deposuna yükleme ve Delta sürüm/kesinti deneyini çalıştırma komutları henüz eklenmemiştir.

## Başlangıç Kiti

[BSM461 Proje Kiti](https://github.com/sumeyyekaynak/bsm461-proje-kit)
