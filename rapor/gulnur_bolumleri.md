## Z10 – Veri Kalitesi, KVKK ve Görselleştirme

### 1. Veri kalitesi analizi

B231210029 grup koduyla üretilen 3.000.000 haber kaydı, S3 nesne depolama sistemi üzerinden Apache Spark kullanılarak analiz edilmiştir. Veri setindeki eksik alanlar, geçersiz zaman bilgileri ve tekrarlanan haber kimlikleri incelenmiştir.

### 2. Veri temizleme kararları

| Veri kalitesi problemi | Kayıt sayısı | Temizleme kararı |
|---|---:|---|
| Eksik haber kimliği | 1.212 | Kayıt elenir. |
| Eksik olay zamanı | 0 | Kayıt elenir. |
| Geçersiz zaman | 0 | Kayıt elenir. |
| Eksik kaynak | 1.196 | Bilinmiyor olarak işaretlenir. |
| Eksik kategori | 1.266 | Bilinmiyor olarak işaretlenir. |
| Eksik başlık | 1.214 | Metin aramasında dikkate alınmaz. |
| Eksik metin | 1.188 | Metin aramasında dikkate alınmaz. |
| Tekrarlanan haber | 5.968 | Haber kimliğine göre tekrarlar elenir. |

Eksik alan sayıları ham veri üzerinden hesaplanmıştır. Bir kayıt birden fazla eksik alan içerebilir. Bu nedenle eksik alan sayılarının toplamı, elenen kayıt sayısını ifade etmemektedir.

### 3. Temizleme sonuçları

- Başlangıç kayıt sayısı: 3.000.000
- Geçersiz olduğu için elenen kayıt: 1.212
- Tekrar nedeniyle elenen kayıt: 5.968
- Toplam elenen kayıt: 7.180
- Temizleme kriterlerini karşılayan kayıt: 2.992.820
- Korunan kayıt oranı: %99,7607
- Elenen kayıt oranı: %0,2393

Ham veriler değiştirilmeden temizleme işleminin sonuçları ölçülmüştür. Z10 betiği temiz kayıt sayısını ölçer; normalize edilmiş tabloyu ayrıca yazmaz. Kaynak ve kategori normalizasyonu Z7 ve Z9 işlerinde uygulanır.

### 4. Görselleştirme ve bulgular

![Alanlara göre eksik veri sayıları](../kanit/z10_eksik_veriler.png)

**Grafik 1:** Eksik veri sayıları incelendiğinde en fazla eksikliğin 1.266 kayıt ile kategori alanında bulunduğu görülmektedir. Olay zamanı alanında ise eksik değer tespit edilmemiştir.

![Elenen kayıtların nedenleri](../kanit/z10_temizleme.png)

**Grafik 2:** Elenen kayıtların yaklaşık %83,12'si tekrarlanan haberlerden, %16,88'i ise geçersiz kayıtlardan oluşmaktadır. Bu sonuç, haber kimliğine dayalı tekrar kontrolünün veri kalitesi açısından önemini göstermektedir.

### 4.1. Toplu analiz sorularına ilişkin ekip grafikleri

Aşağıdaki grafikler Zeynep Baran'ın yerel Spark deneyinden alınmıştır; S3 üzerinde yeniden ölçülmüş sonuçlar değildir. Saatler Türkiye saatidir.

![B1 – Saat ve kategori bazında yayın yoğunluğu](../kanit/batch-yerel/b1.png)

**B1 bulgusu:** 14 günlük yerel sonuçta tüm kategoriler toplamında saat 09.00 dilimi 200.038, 10.00 dilimi 199.932 haber ile en yoğun iki saat dilimidir.

![B2 – Kaynak ve kategori dağılımı](../kanit/batch-yerel/b2.png)

**B2 bulgusu:** gazete-merkez yayınlarının %65,07'si kültür; ajans-guney yayınlarının %64,99'u ekonomi kategorisindedir. Bu, kaynakların farklı yayın profillerine sahip olduğunu gösterir.

### 5. KVKK değerlendirmesi

Projede sentetik haber verileri kullanılmaktadır. Veri şemasında doğrudan kişisel kimlik bilgilerine ayrılmış alanlar bulunmamaktadır. Ancak gerçek haber metinlerinin kullanılması durumunda kişisel verilerin bulunabileceği dikkate alınmalıdır.

Bu kapsamda aşağıdaki önlemler önerilmektedir:

- Kişisel verilerin anonimleştirilmesi veya maskelenmesi.
- Gereksiz kişisel verilerin toplanmaması.
- Yetkilendirme ve erişim kontrolünün uygulanması.
- Ham verilerin senaryo gereği 30 gün saklanması.
- Saklama süresi sonunda gerekli silme işlemlerinin gerçekleştirilmesi.
- Gerçek kişisel verilerin herkese açık GitHub deposunda paylaşılmaması.

### 6. Karşılaşılan teknik sorun ve çözümü

İlk Spark çalıştırmasında bellek yetersizliği nedeniyle SparkOutOfMemoryError hatası alınmıştır. Eş zamanlı işlem sayısı ikiye düşürülmüş ve shuffle bölüm sayısı 64 olarak belirlenmiştir. Bu düzenlemenin ardından 3 milyon kaydın tamamı başarıyla analiz edilmiştir.

### 7. Kanıt dosyaları

- `is/z10_veri_kalitesi.py`
- `analiz/z10_grafikler.py`
- `kanit/z10_kalite.csv`
- `kanit/z10_eksik_veriler.png`
- `kanit/z10_temizleme.png`


## Z7 – Delta Lake, Sürüm Yönetimi ve Time Travel

### 1. Delta Lake tablosunun oluşturulması

B231210029 grup koduyla üretilen 3.000.000 haber kaydı Apache Spark ile temizlenmiştir. Temizleme sonucunda elde edilen 2.992.820 haber kaydı kategori bazında gruplandırılarak `s3a://tablolar/haber_z7` adresinde Delta Lake formatında saklanmıştır.

### 2. Sürüm yönetimi ve Time Travel

İlk yazma işlemi sonrasında kategori özetlerinin durum alanı güncellenerek ikinci bir tablo sürümü oluşturulmuştur.

| Sürüm | İşlem | Durum |
|---|---|---|
| 0 | WRITE | ilk_surum |
| 1 | UPDATE | onaylandi |

Delta History kullanılarak işlem geçmişi görüntülenmiştir. Time Travel özelliği ile versionAsOf parametresi kullanılarak her iki sürüm ayrı ayrı okunmuştur.

Her iki sürümde de kategori bazındaki haber sayıları korunmuş, yalnızca durum alanı değişmiştir. Böylece geçmiş tablo sürümlerine erişilebildiği deneysel olarak doğrulanmıştır.

### 3. Kesintili yazma deneyi

Delta Lake ve normal Parquet formatlarının veri bütünlüğü açısından karşılaştırılması amacıyla kontrollü bir deney gerçekleştirilmiştir.

Bu ilk kontrollü deney gerçek haber satırları yerine Spark range ile üretilen sentetik test satırlarını kullanmıştır; yönergede istenen gerçek haber verisiyle tekrar deneyinin yerine geçmez.

Her iki formatta 10.000 başlangıç kaydı oluşturulmuştur. Ardından 1.000.000 yeni kayıtla overwrite işlemi başlatılmış ve yazma sırasında Ctrl+C ile kesinti uygulanmıştır.

| Ölçüt | Delta Lake | Parquet |
|---|---|---|
| Başlangıç kayıt sayısı | 10.000 | 10.000 |
| Kesinti sonrası okuma | Başarılı | Başarısız |
| Okunabilen eski kayıt | 10.000 | Belirlenemedi |
| Kesinti sonrası mantıksal tablo okunabilirliği | Korundu | Korunamadı |

Parquet tablosunda UNABLE_TO_INFER_SCHEMA hatası alınmıştır. Delta Lake tablosunda ise 10.000 orijinal kayıt eksiksiz okunmuştur.

Delta Lake, işlem günlüğü ve atomik commit mekanizması sayesinde tamamlanmamış yazma işlemlerini geçerli tablo sürümüne dahil etmemektedir. Normal Parquet formatında aynı işlem yönetimi mekanizması bulunmadığından kesintili overwrite işlemi tablonun okunamaz hale gelmesine neden olabilmektedir.

### 4. Kanıt dosyaları

- is/z7_delta.py
- is/z7_kirilma.py
- kanit/z7_delta_history.txt
- kanit/z7_delta_kirilma.txt
- kanit/z7_parquet_kirilma.txt

### 5. Grup haber verisiyle ek kesinti deneyi

Ham haber veri setinden 10.000 geçerli başlangıç satırı ve 1.000.000 satırlık hedef yazma işlemi kullanılmıştır. Önceki range deneyinden ayrı S3 önekleri kullanılmıştır.

| Kesinti sonrası gözlem | Delta | Parquet |
|---|---:|---:|
| Okunabilen satır | 10000 | 10000 |
| Orijinal durumlu satır | 10000 | 10000 |

Her iki biçimde de başlangıç tablosu okunabilir kalmıştır. Kesintinin fiziksel dosya değişikliklerinden önce gerçekleşmiş olması mümkündür; yazmanın hangi aşamasında kesildiği doğrulanmamıştır. Bu nedenle bu tekrar tek başına atomiklik farkını kanıtlamaz. Önceki sentetik deneyde Parquet okuma hatası gözlenmişti. İki deney birlikte raporlanmıştır. Yeni kanıtlar: `kanit/z7_haber_delta.txt`, `kanit/z7_haber_parquet.txt`.

## Z11 – Kırılma Noktası: Depolama Katmanında Yazma Kesintisi

**Sorumlu:** Gulnur Naghiyeva

**Kırılma noktası:** Spark tarafından nesne depolama sistemine yapılan yazma işleminin kesintiye uğraması.

**Deney yöntemi:** Delta Lake ve Parquet tablolarında overwrite işlemi başlatılmış ve işlem tamamlanmadan kesinti uygulanmıştır.

**Belirti:** Parquet tablosunun kesinti sonrasında okunamaması.

**Tespit yöntemi:** Spark okuma işlemi, kayıt sayısı kontrolü ve hata mesajlarının incelenmesi.

**Deney sonucu:** Delta Lake 10.000 orijinal kaydı korurken Parquet tablosunda şema çıkarım hatası oluşmuştur.

**Önerilen çözüm:** Kritik tablolarda Delta Lake kullanılması, işlem geçmişinin izlenmesi, düzenli veri bütünlüğü kontrollerinin gerçekleştirilmesi ve başarısız işlemlerin kontrollü şekilde yeniden çalıştırılması.

**Sınırlılık:** Deney yerel Docker ortamında gerçekleştirilmiştir. Kesinti sonrasındaki tablo okunabilirliği ölçülmüş, fiziksel dosya kaybı ve üretim ortamındaki kurtarma süresi ayrıca ölçülmemiştir.

## Z9 – Elasticsearch ve Türkçe Metin Analizi

### 1. Elasticsearch kurulumu ve indeksleme

Haber metinlerinin aranabilir hale getirilmesi amacıyla Elasticsearch 8.15.3 kullanılmıştır. B231210029 grup koduyla üretilen 3.000.000 haber kaydından 10.000 temiz haber seçilerek `haberler_z9` isimli indekse aktarılmıştır.

Yerel çalışma ortamının kaynak tüketimini sınırlamak amacıyla arama deneyi 10.000 kayıt üzerinden gerçekleştirilmiştir.

| Ölçüt | Sonuç |
|---|---:|
| Başarılı indeksleme | 10.000 |
| Hatalı indeksleme | 0 |
| Toplam indeks kaydı | 10.000 |
| Başarı oranı | %100 |

### 2. Mapping tasarımı

| Alan | Veri tipi |
|---|---|
| haber_id | keyword |
| olay_zamani | date |
| kaynak | keyword |
| kategori | keyword |
| baslik | text |
| metin | text |

Başlık ve metin alanlarında Türkçe analizör kullanılmış, karşılaştırma amacıyla standard analizörlü alt alanlar oluşturulmuştur. Yerel ortamda bir shard ve sıfır replica kullanılmıştır.

### 3. Türkçe ve standard analizör karşılaştırması

Analizörlerin Türkçe ekler üzerindeki etkisini incelemek amacıyla dört farklı kelime biçimi test edilmiştir.

| Girdi | Standard analyzer | Türkçe analyzer |
|---|---|---|
| ihracat | ihracat | ihracat |
| ihracattaki | ihracattaki | ihracat |
| ihracatların | ihracatların | ihracat |
| ihracatımızdan | ihracatımızdan | ihracat |

Standard analizör kelimelerin eklerini korurken Türkçe analizör dört kelimeyi de aynı köke indirgemiştir.

### 4. Metin arama deneyi

Aynı veri setinde ihracat kelimesi kullanılarak match sorgusu gerçekleştirilmiştir.

| Analizör | Eşleşen haber sayısı |
|---|---:|
| Türkçe analyzer | 1.185 |
| Standard analyzer | 0 |

Türkçe analizör, ihracat kelimesinin farklı eklerle kullanıldığı haberleri bulmuştur. Standard analizör aynı sorguda sonuç döndürmemiştir. Eşleşme oranı %11,85; örnek BM25 skoru 2,9771'dir.

### 5. Kaynak bazında toplama sorgusu

| Kaynak | Haber sayısı |
|---|---:|
| ajans-kuzey | 4.602 |
| ajans-guney | 2.004 |
| gazete-merkez | 1.282 |
| portal-hizli | 868 |
| yerel-haber | 681 |
| ekonomi-gunluk | 561 |
| bilinmiyor | 2 |
| Toplam | 10.000 |

Ajans-kuzey örneklemin %46,02'sini oluşturmaktadır.

### 6. Sonuç ve sınırlılıklar

Türkçe analizör bu sorguda daha geniş eşleşme sağlamıştır. Kullanılan 10.000 kayıt rastgele seçilmemiştir; sonuçlar tüm veri setine genellenemez. Hazır Türkçe analizör ve standard analizör aynı mapping üzerinde karşılaştırılmıştır. `ihracatımızdan` biçiminin köke indirgenmesi analizör çıktısında doğrulanmıştır; doğrudan arama deneyi `ihracat` ile yapılmıştır. Etiketli doğruluk ölçümü ve dağıtık performans testi yapılmamıştır.

### 7. Kanıt dosyaları

- `is/z9_elasticsearch.py`
- `kanit/z9_elasticsearch.txt`

### 8. Özel Türkçe analizör ile doğrulama deneyi

Yeni deneyde `haber_turkce` adlı özel analizör tanımlanmıştır. Standard tokenizer, apostrophe, Türkçe lowercase, Türkçe stop ve Türkçe stemmer filtreleri kullanılmıştır. Ayrı deney indeksinde 10.000 kayıt başarıyla indekslenmiş, hata sayısı sıfır olmuştur.

| Sorgu | Özel Türkçe analizör | Standard analizör |
|---|---:|---:|
| ihracat | 1185 | 0 |
| ihracatımızdan | 1185 | 345 |

Hazır Türkçe analizör ve özel analizör, dört örnek sözcüğü de ihracat köküne indirgemiştir. Ekli sorguda özel analizör 840 ek eşleşme, yaklaşık 3,43 kat sonuç sağlamıştır. Bu sonuç erişim kapsamını gösterir; etiketli doğruluk ölçümü değildir. Kaynak dağılımı önceki deneyle aynıdır. Yeni kanıt: `kanit/z9_ozel_analyzer.txt`.

## Z6 – MongoDB ve Servis Deposu

### 1. Servis deposu seçimi

Apache Spark ile hesaplanan haber analizlerinin düşük gecikmeyle sorgulanabilmesi amacıyla MongoDB 7.0.50 kullanılmıştır.

3.000.000 ham haber kaydının temizlenmesi sonucunda elde edilen 2.992.820 habere ait kategori özetleri Delta Lake üzerinden okunarak MongoDB'ye aktarılmıştır.

MongoDB içerisinde `haber_analitigi` veri tabanı ve `kategori_ozetleri_z6` koleksiyonu oluşturulmuştur. Koleksiyona toplam dokuz kategori özeti yazılmıştır.

### 2. Erişim desenleri

Senaryo kartında servis sorguları için p99 gecikme sınırı 200 ms olarak belirlenmiştir.

| Sorgu | Kullanım amacı | Öngörülen sıklık | p99 hedefi |
|---|---|---|---:|
| Kategori sorgusu | Belirli kategorinin haber sayısını öğrenmek | Kullanıcı isteğinde | 200 ms |
| En yoğun üç kategori | Gündemdeki yoğun kategorileri göstermek | Dakikada bir | 200 ms |
| Tüm kategoriler | Genel haber dağılımını görüntülemek | Pano açılışında | 200 ms |

Sorgu sıklıkları uygulama tasarımı kapsamında önerilmiştir; gerçek kullanıcı trafiğinden ölçülmemiştir.

### 3. Veri modeli

Belge tabanlı veri modeli tercih edilmiştir. Her kategoriye ait bilgiler tek belge içerisinde saklanmaktadır.

Örnek belge:

```json
{
    "_id": "ekonomi",
    "kategori": "ekonomi",
    "haber_sayisi": 750276,
    "durum": "onaylandi"
}
```

Kategoriye ait bilgiler birlikte sorgulandığından referans kullanmak yerine aynı belge içerisinde saklama yaklaşımı tercih edilmiştir. Böylece ek bir koleksiyon sorgusuna ihtiyaç duyulmamaktadır.

Kategori adı benzersiz belge anahtarı olarak kullanılmıştır. Upsert yöntemi sayesinde aynı kategori yeniden yazıldığında yeni bir belge oluşturmak yerine mevcut belge güncellenmektedir.

Haber sayısına göre azalan sıralama indeksi oluşturulmuştur.

### 4. Shard anahtarı ve dağıtım riski

Mevcut sistem tek düğümlü MongoDB ortamında çalışmaktadır. Fiziksel sharding uygulanmamıştır.

Sistem büyüdüğünde ve tarihsel kategori özetleri tutulduğunda kategori ve zaman bilgisinden oluşturulan benzersiz belge kimliğinin hash değeri üzerinden dağıtım yapılması değerlendirilebilir.

Yalnızca monoton artan tarih veya sıra numarasının shard anahtarı olarak kullanılması, yeni kayıtların belirli bir shard üzerinde yoğunlaşmasına ve sıcak nokta oluşmasına neden olabilir.

Yalnızca kategori alanının kullanılması da düşük kategori çeşitliliği ve dengesiz dağılım nedeniyle ölçeklenebilirliği sınırlayabilir.

Hash tabanlı dağıtım yükün dengelenmesine yardımcı olurken tarih aralığı sorgularının birden fazla shard'a yönlendirilmesi gerekebilir.

### 5. Performans ölçümü

Her sorgu için önce 10 ısınma sorgusu, ardından 200 ölçüm sorgusu çalıştırılmıştır. Toplam 600 gecikme ölçümü gerçekleştirilmiştir.

| Sorgu | Ortalama (ms) | p99 (ms) | Hedef (ms) | Sonuç |
|---|---:|---:|---:|---|
| Kategori sorgusu | 1,3476 | 2,6254 | 200 | Başarılı |
| En yoğun üç kategori | 1,3038 | 2,3979 | 200 | Başarılı |
| Tüm kategoriler | 1,6398 | 7,1236 | 200 | Başarılı |

Bütün sorgular senaryo kartındaki gecikme hedefini karşılamıştır. En yüksek p99 gecikmesi 7,1236 ms olarak ölçülmüştür.

### 6. Analiz sonuçları

MongoDB üzerinden yapılan sorguda en fazla haber yayımlanan üç kategori belirlenmiştir.

| Kategori | Haber sayısı |
|---|---:|
| Ekonomi | 750.276 |
| Kültür | 512.280 |
| Spor | 288.725 |

### 7. Alternatif teknolojiler ve seçim gerekçesi

Redis, düşük gecikmeli önbellekleme işlemlerinde kullanılabilir. PostgreSQL ise ilişkisel veri modeli ve karmaşık ilişkisel sorgular için uygun bir alternatiftir.

Bu projede hazır analiz sonuçlarının bağımsız belgeler şeklinde saklanması, esnek veri modeli, indeksleme ve upsert desteği nedeniyle MongoDB tercih edilmiştir.

### 8. Sonuç ve sınırlılıklar

MongoDB, yerel deney ortamında servis sorgularının gecikme hedefini karşılamıştır.

Ölçümler dokuz özet belge, tek istemci ve tek düğümlü MongoDB ortamında gerçekleştirilmiştir. Yüksek eşzamanlı kullanıcı trafiği, dağıtık küme performansı ve alternatif veri tabanlarının performansı ölçülmemiştir.

### 9. Kanıt dosyaları

- is/z6_sonuc_aktar.py
- analiz/z6_mongodb.py
- kanit/z6_sonuclar.json
- kanit/z6_mongodb.txt
- kanit/z6_mongodb_olcumler.csv