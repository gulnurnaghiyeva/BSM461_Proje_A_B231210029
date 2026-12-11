# Zeynep'in toplu haber analizi ve ekip devri
Bu arşiv açık GitHub deposunun köküne **eklenecek dosyaları** içerir. Çalışma raporundaki görev sahipleri korunmuştur. Raporun ve katkı beyanının doğrulanması ekibe aittir.
## Elinizde olan kanıt
- Yerel Spark 3.5.3, Java 21, üç iş parçacığı ve sekiz shuffle bölümü. 3 milyon JSONL kaydı, 14 UTC gün bölümü. Kit veri üretme mantığı aynen kullanıldı. Dosya yazma hedefi yerel diske yönlendirildi ve referans tarih 11 Aralık 2026 UTC olarak sabitlendi. Üreticinin logundaki s3:// önekleri mantıksal anahtarlardır; uretim.log yerel çalışmaya aittir.
- kanit/batch-yerel içindeki b1.csv ve b2.csv küçük iş sonuçlarıdır. Pay 0–1 aralığındadır. Tarih ve saat Türkiye saatine göredir.
- Her nitelikli haber bir kez sayılır. Eksik kaynak veya kategori bilinmiyor olarak tutulur. Eksik metni bulunan haber yayın sayısına girer. Arama indeksinde metni olmayanlar ayrı ele alınmalıdır. Kaynak kimliği belirsiz olanlar left join ile tutulur. Bu davranış A1/A2 için ekipçe eşleştirilmelidir.
- Kitteki üretici her bağımsız çalıştırmada kimlik sayacını baştan başlatır. Ayrı üretim oturumlarının verilerini aynı kimlik uzayında birleştirmeyin. Varsayılan üretim dosyaları değiştirebilir. Ana ekip ortamında ham veriyi sadece ortak veri sorumlusu üretmelidir.
## Ekip kitinde yapacağınız doğrulama
Depo kökünde, Docker açıkken çalışın. Spark işinin çıktı adresinde var olan kendi türev tablolarınız varsa yeni bir çıktı öneki seçin ve ekiple paylaşın. Üretim komutu sadece ham haber verisi henüz yoksa kullanılmalıdır.
```sh
docker compose up -d
bash dogrula.sh --tam
# Ortak ham veri henüz oluşturulmadıysa:
docker compose exec -T araclar python araclar/uretici.py --grup B231210029 --sablon haber --toplu 3000000 --gun 14
docker compose exec -T spark spark-submit is/haber_toplu.py --cikti s3a://islenmis --kanit kanit/batch-s3
```
Ortam doğrulamasını kanit/ortam.png olarak kaydedin. Kafka ve S3'e ek olarak arama/servis kullanılacaksa önce ilgili profilleri açın. S3 çalışmasının süresi yerel diskten farklı çıkabilir. Raporda kullandığınız her sonuç için çalışma ortamını belirtin. Yeni verinin gün aralığı değişirse grafikleri yeniden üretin. Birden fazla kişinin aynı yolları eşzamanlı yazmasını önleyin.
## Gülnur'a teslim
- Temiz haberler: s3a://islenmis/haber/ (tarih bölümü). haber_id, olay_zamani, kaynak, kategori, baslik, metin, tarih. Grup kitinde çalıştırılınca oluşur.
- B1: s3a://islenmis/sonuclar/batch/b1/ → tarih, saat, kategori, count.
- B2: s3a://islenmis/sonuclar/batch/b2/ → kaynak, tur, sehir, kategori, count, pay.
- Z6 için B1/B2 CSV'lerini hemen kullanabilirsiniz. Z7 ve Z9 için temiz haberler gerekir. S3 dosyaları ayrı makineler arasında kendiliğinden paylaşılmaz.
- Grafik üretimi: pandas ve matplotlib bulunan ortamda `python analiz/grafikler.py kanit/batch-s3`.
## Yerel deneyi yeniden üretme
Python 3, PySpark 3.5.3, Java, pandas ve matplotlib gerekir. Bu komutlar yerel yeniden üretim içindir. Orijinal kitin araclar/ klasörü çalışma dizininde bulunmalıdır.
```sh
python analiz/yerel_uret.py . /tmp/bsmdata
spark-submit --master 'local[3]' --driver-memory 1600m is/haber_toplu.py --ham file:///tmp/bsmdata/ham --cikti file:///tmp/bsmdata/islenmis --kanit kanit/batch-yerel
python analiz/kalite.py /tmp/bsmdata/ham/haber kanit/kalite.csv
python analiz/bolumleme.py /tmp/bsmdata/ham/haber kanit/bolumleme.csv
spark-submit --master 'local[3]' analiz/kirilma.py /tmp/bsmdata/islenmis/haber kanit/kirilma-deneyi.json
python analiz/grafikler.py kanit/batch-yerel
```
Yerel kırılma deneyi geçici klasördeki üç dosyanın kopyası üzerinde çalışır. Ana dosyalara dokunmaz. Z11 için gerçek bir deneydir. Z7 Delta kesinti karşılaştırması ve Z8 yeniden başlatma deneyi ayrıca yürütülmelidir.
## Teslim
Bu adımları Fatime'nin Z8 ve Gülnur'un Z6/Z7/Z9 komutlarıyla birleştirerek ana README'ye alın. Ekip kendi Docker ortamında baştan denedikten sonra bütün kod/kanıtların son commit'ine teslim tag'ini gönderir. Rapor kapağına hash yazılır. SABİS'e bir üye iki PDF yükler. Katkılar üç üye tarafından onaylanır.
