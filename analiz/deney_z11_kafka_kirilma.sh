#!/usr/bin/env bash
set -e

kafka_bekle() {
  local T0=$(date +%s)
  for i in $(seq 1 45); do
    if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
      local T1=$(date +%s)
      echo $((T1 - T0))
      return 0
    fi
    sleep 1
  done
  echo "-1"
  return 1
}

s3_temizle() {
  local ETIKET=$1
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
PYCLEAN
}

echo "============================================================"
echo "Z11-A: GECICI KAFKA KESINTISI (20 sn) + KURTARMA (acks=all)"
echo "============================================================"
rm -f kanit/akis_progress_z11_a.jsonl kanit/uretici_z11_a.log kanit/spark_z11_a.log kanit/spark_z11_a_restart.log

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic haberler-z11-a >/dev/null 2>&1 || true
sleep 2
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic haberler-z11-a --partitions 6 --replication-factor 1
s3_temizle "z11_a"

docker compose exec -T spark spark-submit is/akis_haber.py \
  --konu haberler-z11-a --cikti s3 --pencere-sn 60 --watermark-sn 60 --trigger-sn 10 \
  --etiket z11_a --baslangic earliest --sure 150 > kanit/spark_z11_a.log 2>&1 &
SPARK_PID=$!
sleep 18

echo "Uretici basladi (100 sn, hiz=50, acks=all)..."
docker compose exec -T araclar python araclar/uretici.py \
  --grup B231210029 --sablon haber --konu haberler-z11-a --hiz 50 --sure 100 --acks all \
  > kanit/uretici_z11_a.log 2>&1 &
PROD_PID=$!

echo "30 sn normal calisma..."
sleep 30

T_STOP=$(date +%s)
echo ">>> KAFKA DURDURULUYOR (docker compose stop kafka) <<<"
docker compose stop kafka
sleep 20

echo ">>> KAFKA YENIDEN BASLATILIYOR (docker compose start kafka) <<<"
docker compose start kafka
MTTR=$(kafka_bekle)
T_READY=$(date +%s)
OUTAGE=$((T_READY - T_STOP))
echo "Kafka geri geldi -> toplam kesinti=${OUTAGE}s, toparlanma(MTTR)=${MTTR}s"

wait "$PROD_PID" || true
echo "Uretici bitti."

sleep 5
if kill -0 "$SPARK_PID" 2>/dev/null; then
  SPARK_DURUM="otomatik_baglandi"
  echo "Spark kesintiyi atlatip otomatik devam etti; son batch'ler bekleniyor..."
  wait "$SPARK_PID" || true
else
  SPARK_DURUM="hata_verdi_checkpoint_ile_kurtarildi"
  echo "Spark kesintide durdu -> ayni checkpoint'ten yeniden baslatiliyor (45 sn)..."
  docker compose exec -T spark spark-submit is/akis_haber.py \
    --konu haberler-z11-a --cikti s3 --pencere-sn 60 --watermark-sn 60 --trigger-sn 10 \
    --etiket z11_a --baslangic earliest --sure 45 > kanit/spark_z11_a_restart.log 2>&1 || true
fi

docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic haberler-z11-a \
  | tee kanit/offsets_z11_a.txt

uzun_kesinti() {
  local ETIKET=$1
  local KONU=$2
  local ACKS=$3
  echo ""
  echo "============================================================"
  echo "Z11-B ($ETIKET): UZUN KESINTI (acks=$ACKS, t=12s stop)"
  echo "============================================================"
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$KONU" >/dev/null 2>&1 || true
  sleep 2
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$KONU" --partitions 6 --replication-factor 1

  docker compose exec -T araclar python araclar/uretici.py \
    --grup B231210029 --sablon haber --konu "$KONU" --hiz 50 --sure 30 --acks "$ACKS" \
    > "kanit/uretici_${ETIKET}.log" 2>&1 &
  local PPID_U=$!

  sleep 12
  echo ">>> KAFKA DURDURULUYOR (uretici bitene kadar kapali kalacak) <<<"
  docker compose stop kafka
  wait "$PPID_U" || true
  echo "Uretici sonlandi. Kafka geri aciliyor..."
  docker compose start kafka
  kafka_bekle >/dev/null

  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$KONU" \
    | tee "kanit/offsets_${ETIKET}.txt"
}

uzun_kesinti "z11_b_all"   "haberler-z11-b-all"   "all"
uzun_kesinti "z11_b_acks0" "haberler-z11-b-acks0" "0"

python3 - "$OUTAGE" "$MTTR" "$SPARK_DURUM" << 'PYMETA'
import json, sys
json.dump({
    "z11_a_outage_sec": int(sys.argv[1]),
    "z11_a_mttr_sec": int(sys.argv[2]),
    "z11_a_spark_durum": sys.argv[3],
}, open("kanit/z11_meta.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
PYMETA

python3 analiz/z11_ozet.py
echo "=== SPARK Z11-A LOG SONU (HATA / RECONNECT IZLERI) ==="
grep -E "WARN|ERROR|Exception|Disconnected|b=" kanit/spark_z11_a.log | tail -n 15 || true
