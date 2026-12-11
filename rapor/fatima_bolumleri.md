# BSM461 Proje A — Grup B231210029 (Haber Şablonu)
## Fatima Najafzade Bölümleri: Z1, Z3, Z8 ve Z11

---

## Z1 — Ölçek Hesabı ve Kapasite Kararı

Senaryo kartı parametreleri (`kanit/senaryo.txt`): ortalama hız $r = 20\text{ olay/s}$, tepe çarpanı $k = 4$, saklama süresi $d = 30\text{ gün}$, uyarı gecikmesi $\le 600\text{ s}$, kabul edilen veri kaybı $\le \%1$, geç veri oranı $\%1$ (en fazla $2\text{ dk}$).

3.000.000 adet ham haber JSON kaydı (`933,85 MB`, 14 günlük geçmiş) üzerinde `analiz/z1_z3_olcum.py` ile ölçülen gerçek UTF-8 olay boyutu:
* **Ortalama ($b$):** `326,40 bayt` (`min = 140 B`, `p50 = 326 B`, `p99 = 354 B`, `max = 375 B`).

| Ölçüt | Formül | 1x (Senaryo) | 10x Ölçek | 100x Ölçek |
| :--- | :--- | :---: | :---: | :---: |
| Ortalama hız | $r$ | 20 olay/s | 200 olay/s | 2.000 olay/s |
| Tepe hız | $r \times k$ | 80 olay/s | 800 olay/s | 8.000 olay/s |
| Günlük olay | $r \times 86.400$ | 1.728.000 | 17.280.000 | 172.800.000 |
| Ham günlük hacim | $r \cdot b \cdot 86.400 / 10^9$ | 0,5640 GB/gün | 5,64 GB/gün | 56,40 GB/gün |
| Ham 30 gün saklama | $\text{günlük} \times 30$ | 16,9208 GB | 169,21 GB | 1.692,08 GB (~1,69 TB) |
| Parquet 30 gün saklama | $16{,}9208 \times q$ | *(Toplu katmandan $q$ ile güncellenecek)* | — | — |

**Eşik ve mimari değerlendirmesi:** 1x ölçekte 16,92 GB ham veri ve 80 olay/s tepe yük tek bir sunucuda (ör. PostgreSQL + tek düğümlü işlemci) karşılanabilir. Ancak 10x ölçekte günlük 5,64 GB metin verisinin Türkçe tam metin indekslenmesi ve Spark shuffle/state belleği tek düğümü zorlamaya başlar; 100x ölçekte (8.000 olay/s tepe hız, 1,69 TB ham arşiv) Kafka + Spark + nesne depolama (S3/Parquet) tabanlı yatay ölçeklenen dağıtık mimari zorunludur.

---

## Z3 — Bölümleme, Sıcak Nokta ve Tekilleştirme Analizi

### 1. Veri Kalitesi ve Tekrarlı `haber_id` Etkisi
3.000.000 ham satırın kalite ve tekillik analizi (`analiz/z1_z3_olcum.py`):
* Eksik `haber_id`: **1.212** · Geçersiz zaman damgası: **0** · Eksik `kaynak`: **1.196** · Eksik `kategori`: **1.266**.
* Geçerli kayıt sayısı: **2.998.788** · Benzersiz `haber_id`: **2.992.820** · Tekrarlı kayıt: **5.968 (%0,199)**.
* En yoğun kaynak `ajans-kuzey` tekilleştirme öncesi **1.382.842**, sonrası **1.380.157** haber sayısına düşmüştür (**2.685 haberlik şişme** engellenmiştir).

### 2. Bölüm Anahtarı Karşılaştırması (8 Bölüm Simülasyonu)

| Aday Anahtar | Farklı Değer | En Büyük Anahtar ve Payı | 8 Bölüm Dağılımı | Max / Ort. |
| :--- | :---: | :--- | :--- | :---: |
| `kaynak` | 7 | `ajans-kuzey` (%46,12) | `[373322, 0, 1544357, 0, 204264, 1190, 0, 869687]` | **4,128x** |
| `kategori` | 9 | `ekonomi` (%25,07) | `[1038637, 576553, 287545, 287916, 0, 289889, 512280, 0]` | **2,776x** |
| `kaynak_tuz4` | 28 | `ajans-kuzey_3` (%11,57) | `[132482, 479878, 395639, 285291, 504400, 834745, 319217, 41168]` | **2,231x** |
| `kaynak_tuz8` | 56 | `ajans-kuzey_3` (%5,79) | `[221509, 265107, 449228, 423783, 503302, 417776, 551328, 160787]` | **1,474x** |
| `haber_id` | 2.992.820 | Tekil (%0,00) | `[374402, 374259, 374178, 374589, 373773, 373252, 373746, 374621]` | **1,001x** |

### 3. Gerçek Kafka Bölüm Dağılımı ile Simülasyon Farkı
Üretici (`araclar/uretici.py`) Kafka mesaj anahtarı olarak `key=kaynak` kullanmaktadır. 6 bölümlü `haberler` konusuna gönderilen 1.000 olaylık testte (4 kasıtlı tekrar ile toplam **1.004 mesaj**) gerçek bölüm dağılımı **`[0, 510, 196, 212, 0, 86]`** olarak ölçülmüştür (`kanit/kafka-gercek-dagilim.txt`):
* Bölüm 1 tek başına yükün **%50,80**'ini almış (**max/ortalama = 3,048x**), Bölüm 0 ve Bölüm 4 tamamen boş kalmıştır.
* **Çözüm:** Kaynak içi kesin sıralama gerekmeyen akış ve toplu toplamalar için Kafka/Spark tarafında **8'li tuzlama (`kaynak + "_" + hash(haber_id) % 8`)** sıcak noktayı **4,128x → 1,474x** seviyesine indirmekte, ardından iki aşamalı toplama ile kesin kaynak toplamı elde edilmektedir.

---

## Z8 — Akış Hattı Tasarımı ve Deneyleri (`is/akis_haber.py`)

### 1. Kafka Konusu, Pencere, Watermark ve Teslim Garantisi
* **Kafka konusu:** `haberler`, **6 bölüm**, yerel ortamda `RF=1` (üretimde `RF=3`, `min.insync.replicas=2`). 6 bölüm, 80 olay/s tepe yükün yanında 10x büyüme için paralel tüketici genişleme payı sağlar.
* **Sorgular:**
  * **A1:** 1 dakikalık tumbling pencere içinde kaynak başına haber sayısı (`s3a://islenmis/sonuclar/stream/a1/`).
  * **A2:** 1 dakikalık tumbling pencere içinde kategori hızı (`hiz_olay_dk`) ve 3M geçmiş veriden hesaplanan kategori taban paylarına (`ekonomi %25,07`, `kültür %17,12`, diğerleri `~%9,63`) dayalı $1{,}5\times$ anomali eşiği (`s3a://islenmis/sonuclar/stream/a2/`).
* **Watermark ve pencere:** `60 saniye` tumbling pencere + `60 saniye` watermark + `10 saniye` micro-batch trigger. Maksimum uyarı gecikmesi $\approx 60 + 60 + 10 = 130\text{ s}$ olup senaryo sınırı olan `600 s` hedefinin oldukça altındadır.
* **Tekilleştirme ve garanti:** Kafka üreticisinde `acks=all` ve `enable.idempotence=True` yalnızca ağ tekrarlarını engeller; uygulama katmanındaki kasıtlı tekrarlar (ör. 7.500 olayda +17 tekrar) Spark içinde `withWatermark("olay_zamani", "60 seconds").dropDuplicates(["haber_id", "olay_zamani"])` ile temizlenir. S3 Parquet `append` + S3 checkpoint (`_checkpoint/haber/{a1,a2}`) ile uçtan uca **etkili tam-bir-kez (effectively-once)** pencere çıktısı sağlanır.

### 2. Deney 1 — Geç Veri ve Watermark Duyarlılığı (`hiz=50/s, sure=150s`)

| Ölçüt | Kart Koşulu (`wm_kart`: %1 geç, max 2 dk) | Yüksek Gecikme (`wm_30`: %30 geç, max 2 dk) |
| :--- | :---: | :---: |
| Üretici gönderilen | 7.500 | 7.500 |
| Kafka toplam mesaj | 7.517 (+17 tekrar) | 7.521 (+21 tekrar) |
| Spark'a giren (`A1_kaynak`) | 7.517 | 7.521 |
| **Watermark ile düşürülen** | **33 (%0,44)** | **1.074 (%14,28)** |
| S3 A1 kapanan pencere | 3.005 olay (2 pencere) | 3.778 olay (4 pencere) |
| S3 A2 kapanan pencere / anomali | 3.004 olay (0 anomali) | 3.773 olay (0 anomali) |

**Yorum:** 60 s watermark normal senaryoda kaybı **%0,44** düzeyinde tutarak **≤ %1 kayıp** şartını sağlamıştır. Geç veri oranı %30'a çıkarıldığında düşen olay oranı ~32 kat artarak **%14,28**'e yükselmiş ve SLA ihlal edilmiştir; bu koşulda watermark 120 s'ye çıkarılmalı, karşılığında daha yüksek state belleği ve +60 s ek uyarı gecikmesi kabul edilmelidir.

### 3. Deney 2 — Checkpoint ile Yeniden Başlatma (Çökme Kurtarma)
`haberler-chk` konusunda (`130 s, 50 olay/s`) 50. saniyede Spark `SIGKILL` ile zorla sonlandırılmış, üretici Kafka'ya yazmaya devam ederken 25 saniye beklenmiş ve Spark aynı S3 checkpoint üzerinden yeniden başlatılmıştır:
* Üretici gönderilen: **6.500** · Kafka toplam mesaj: **6.513** (+13 tekrar).
* **Koşu 1 (çökme öncesi):** `batch=[0..5]` → **1.856** satır okundu (`drop_wm=6`).
* **Koşu 2 (checkpoint kurtarma):** `batch=[6..12]` → **4.657** satır okundu (`drop_wm=13`).
* **Toplam okunan:** `1.856 + 4.657 = 6.513` (**Kafka farkı: `0`** — sıfır kayıp, sıfır tekrar okuma).
* S3 A1 çıktısında kapanan 2 pencerede (`2.368` olay, `10` satır) **`0` mükerrer `(pencere_bas, kaynak)`** kaydı doğrulanmıştır.

---

## Z11 — Kırılma Deneyi: Kafka Broker Kesintisi

İki ayrı arıza senaryosu ile sistemin kesinti dayanıklılığı ve veri kaybı ölçülmüştür (`analiz/deney_z11_kafka_kirilma.sh`):

| Senaryo | Kesinti / Toparlanma | Gönderilen | Kafka'ya Ulaşan | Veri Kaybı | Spark / Sistem Sonucu |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Z11-A** (Geçici kesinti, `acks=all`) | 39 sn kesinti · **17 sn MTTR** | 5.000 | **5.011** (+11 tekrar) | **0 (%0,00)** | Otomatik bağlandı; **5.011** okudu (`fark=0`, `drop_wm=18`) |
| **Z11-B1** (Uzun kesinti, `acks=all`) | `t=12s` stop, `flush(10)` aşımı | 1.500 | **601** | **899 (%59,93)** | Tampon zaman aşımına uğrayıp kayboldu |
| **Z11-B2** (Uzun kesinti, `acks=0`) | `t=12s` stop, `flush(10)` aşımı | 1.500 | **601** | **899 (%59,93)** | Onay beklenmediğinden kayıp sessiz oluştu |

**Gözlemler ve mimari sonuçlar:**
1. **Geçici kesintide otomatik toparlanma (Z11-A):** `docker compose stop kafka` sonrası 20 saniye beklenip broker yeniden açıldığında Kafka **17 saniyede** (toplam 39 sn kesinti) hizmete dönmüştür. Üretici bellek tamponu mesajları tuttuğu için **%0,00 veri kaybı** yaşanmış, Spark Structured Streaming ise bağlantı hatasını yeniden denemelerle atlatıp otomatik devam etmiştir. Kesinti süresince biriken mesajlar **`b=6` micro-batch'inde `2.454` satırlık birikme dalgası (catch-up spike)** olarak işlenmiş (normal batch'ler ~501 satır), state satır sayısı geçici olarak `1.492 → 3.934` düzeyine çıkıp normale dönmüştür.
2. **Uzun kesintide tek hata noktası (Z11-B):** Broker kesintisi üreticinin `flush(10)` bekleme süresini aştığında hem `acks=all` hem `acks=0` altında aynı miktarda (**899 / 1.500 = %59,93**) veri kaybı oluşmuştur. Tek brokerlı (`RF=1`) kurulumda broker çökmesi tam kesinti yaratır; `acks=all` tek başına donanım çökmesine karşı değil, çoğaltılmış kümede lider değişiminde veri bütünlüğünü korumak için etkilidir.
3. **Üretim önerisi:** Yüksek erişilebilirlik ve ≤ %1 kayıp hedefi için Kafka kümesi en az **3 broker**, `replication.factor=3`, `min.insync.replicas=2` ile kurulmalı; üretici tarafında teslim callback kontrolü ve uzun kesintilerde devreye giren yerel disk tamponu (fallback/DLQ) eklenmelidir.
