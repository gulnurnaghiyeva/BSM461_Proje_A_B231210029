#!/usr/bin/env bash
set -e

kosu() {
  local ETIKET=$1
  local KONU=$2
  local EK_BAYRAK=$3

  echo ""
  echo "============================================================"
  echo "BASLIYOR: $ETIKET (konu=$KONU, ek=$EK_BAYRAK)"
  echo "============================================================"

  rm -f "kanit/akis_progress_${ETIKET}.jsonl" "kanit/uretici_${ETIKET}.log" "kanit/spark_${ETIKET}.log"

  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$KONU" >/dev/null 2>&1 || true
  sleep 2
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$KONU" --partitions 6 --replication-factor 1

  # Eski S3 deney klasorunu gercek anahtarlarla temizle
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
            if len(p) >= 2:
                cfg[p[0]] = p[1]

ak = cfg.get("spark.hadoop.fs.s3a.access.key")
sk = cfg.get("spark.hadoop.fs.s3a.secret.key")
if not ak or not sk:
    d = json.load(open("/kit/araclar/s3.json", encoding="utf-8"))
    c = d["identities"][0]["credentials"][0]
    ak, sk = c["accessKey"], c["secretKey"]

s3 = boto3.client(
    "s3",
    endpoint_url="http://s3:8333",
    aws_access_key_id=ak,
    aws_secret_access_key=sk,
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)
for pref in [f"sonuclar/stream_{etiket}/", f"_checkpoint/haber_{etiket}/"]:
    res = s3.list_objects_v2(Bucket="islenmis", Prefix=pref).get("Contents", [])
    if res:
        s3.delete_objects(Bucket="islenmis", Delete={"Objects": [{"Key": o["Key"]} for o in res]})
print(f"S3 temizlendi ({etiket}).")
PYCLEAN

  # Spark akisini arka planda baslat (195 sn calisacak)
  docker compose exec -T spark spark-submit is/akis_haber.py \
    --konu "$KONU" --cikti s3 --pencere-sn 60 --watermark-sn 60 --trigger-sn 10 \
    --etiket "$ETIKET" --baslangic earliest --sure 195 > "kanit/spark_${ETIKET}.log" 2>&1 &
  SPARK_PID=$!

  echo "Spark baslatiliyor (18 sn bekleniyor)..."
  sleep 18

  echo "Uretici basladi (150 sn, hiz=50)..."
  docker compose exec -T araclar python araclar/uretici.py \
    --grup B231210029 --sablon haber --konu "$KONU" --hiz 50 --sure 150 $EK_BAYRAK \
    | tee "kanit/uretici_${ETIKET}.log"

  echo "Son micro-batch'lerin tamamlanmasi bekleniyor..."
  wait "$SPARK_PID" || true

  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$KONU" \
    | tee "kanit/offsets_${ETIKET}.txt"
}

kosu "wm_kart" "haberler-wm-kart" ""
kosu "wm_30"   "haberler-wm-30"   "--gec-orani 0.3"

docker compose exec -T spark spark-submit analiz/z8_wm_ozet.py
