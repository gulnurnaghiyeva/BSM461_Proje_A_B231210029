#!/usr/bin/env bash
set -e

KONU="haberler-chk"
ETIKET="chk"

rm -f "kanit/akis_progress_${ETIKET}.jsonl" "kanit/akis_progress_${ETIKET}_run1.jsonl" \
      "kanit/uretici_${ETIKET}.log" "kanit/spark_${ETIKET}_run1.log" "kanit/spark_${ETIKET}_run2.log"

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$KONU" >/dev/null 2>&1 || true
sleep 2
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$KONU" --partitions 6 --replication-factor 1

docker compose exec -T araclar python - "$ETIKET" << 'PYCLEAN'
import json, sys, boto3
from botocore.config import Config
etiket = sys.argv[1]
cfg = {}
with open("/kit/spark-defaults.conf", encoding="utf-8") as f:
    for line in f:
        s = line.strip()
        if s and not s.startswith("#"):
            p = s.split()
            if len(p) >= 2: cfg[p[0]] = p[1]
ak, sk = cfg.get("spark.hadoop.fs.s3a.access.key"), cfg.get("spark.hadoop.fs.s3a.secret.key")
if not ak or not sk:
    c = json.load(open("/kit/araclar/s3.json", encoding="utf-8"))["identities"][0]["credentials"][0]
    ak, sk = c["accessKey"], c["secretKey"]
s3 = boto3.client("s3", endpoint_url="http://s3:8333", aws_access_key_id=ak, aws_secret_access_key=sk,
                  region_name="us-east-1", config=Config(s3={"addressing_style": "path"}))
for pref in [f"sonuclar/stream_{etiket}/", f"_checkpoint/haber_{etiket}/"]:
    res = s3.list_objects_v2(Bucket="islenmis", Prefix=pref).get("Contents", [])
    if res: s3.delete_objects(Bucket="islenmis", Delete={"Objects": [{"Key": o["Key"]} for o in res]})
print("S3 temizlendi (chk).")
PYCLEAN

echo "=== KOSU 1: Spark baslatiliyor ==="
docker compose exec -T spark spark-submit is/akis_haber.py \
  --konu "$KONU" --cikti s3 --pencere-sn 60 --watermark-sn 60 --trigger-sn 10 \
  --etiket "$ETIKET" --baslangic earliest --sure 0 > "kanit/spark_${ETIKET}_run1.log" 2>&1 &
sleep 18

echo "=== Uretici arka planda baslatiliyor (130 sn, hiz=50) ==="
docker compose exec -T araclar python araclar/uretici.py \
  --grup B231210029 --sablon haber --konu "$KONU" --hiz 50 --sure 130 > "kanit/uretici_${ETIKET}.log" 2>&1 &
PROD_PID=$!

echo "50 sn normal akis calisiyor..."
sleep 50

echo "=== COKME SIMULASYONU: Spark SIGKILL ile olduruluyor (uretici devam ediyor!) ==="
docker compose exec -T spark python3 - << 'PYKILL'
import os, signal
me = os.getpid()
for pid in os.listdir("/proc"):
    if pid.isdigit() and int(pid) not in (1, me):
        try:
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode("utf-8", "ignore")
            if "akis_haber.py" in cmd or "SparkSubmit" in cmd:
                os.kill(int(pid), signal.SIGKILL)
                print(f"Olduruldu PID={pid}")
        except Exception:
            pass
PYKILL

cp "kanit/akis_progress_${ETIKET}.jsonl" "kanit/akis_progress_${ETIKET}_run1.jsonl" 2>/dev/null || touch "kanit/akis_progress_${ETIKET}_run1.jsonl"

echo "Spark kapali iken 25 sn bekleniyor (Kafka'da mesaj birikiyor)..."
sleep 25

echo "=== KOSU 2: Spark ayni checkpoint'ten yeniden baslatiliyor (105 sn) ==="
docker compose exec -T spark spark-submit is/akis_haber.py \
  --konu "$KONU" --cikti s3 --pencere-sn 60 --watermark-sn 60 --trigger-sn 10 \
  --etiket "$ETIKET" --baslangic earliest --sure 105 > "kanit/spark_${ETIKET}_run2.log" 2>&1 &
SPARK2_PID=$!

wait "$PROD_PID" || true
echo "Uretici tamamlandi, Spark'in kalan micro-batch'leri bitirmesi bekleniyor..."
wait "$SPARK2_PID" || true

docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$KONU" \
  | tee "kanit/offsets_${ETIKET}.txt"

docker compose exec -T spark spark-submit analiz/z8_chk_ozet.py
