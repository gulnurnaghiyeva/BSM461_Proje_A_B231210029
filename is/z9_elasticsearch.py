import json
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Z9 - Haber Arama Analizi") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")

ES = "http://host.docker.internal:9200"
INDEX = "haberler_z9_ozel"


def request(method, path, data=None, bulk=False):
    headers = {
        "Content-Type": "application/x-ndjson"
        if bulk else "application/json"
    }

    if data is not None:
        if not bulk:
            data = json.dumps(data, ensure_ascii=False)
        data = data.encode("utf-8")

    req = urllib.request.Request(
        ES + path,
        data=data,
        headers=headers,
        method=method
    )

    with urllib.request.urlopen(req, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))


print("Elasticsearch baglantisi:", request("GET", "/")["version"]["number"])

try:
    request("DELETE", "/" + INDEX)
except urllib.error.HTTPError as e:
    if e.code != 404:
        raise

mapping = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "analysis": {
            "filter": {
                "tr_lower": {"type": "lowercase", "language": "turkish"},
                "tr_stop": {"type": "stop", "stopwords": "_turkish_"},
                "tr_stem": {"type": "stemmer", "language": "turkish"}
            },
            "analyzer": {
                "haber_turkce": {
                    "type": "custom", "tokenizer": "standard",
                    "filter": ["apostrophe", "tr_lower", "tr_stop", "tr_stem"]
                }
            }
        }
    },
    "mappings": {
        "properties": {
            "haber_id": {"type": "keyword"},
            "olay_zamani": {"type": "date"},
            "kaynak": {"type": "keyword"},
            "kategori": {"type": "keyword"},
            "baslik": {
                "type": "text",
                "analyzer": "haber_turkce",
                "fields": {
                    "standard": {
                        "type": "text",
                        "analyzer": "standard"
                    }
                }
            },
            "metin": {
                "type": "text",
                "analyzer": "haber_turkce",
                "fields": {
                    "standard": {
                        "type": "text",
                        "analyzer": "standard"
                    }
                }
            }
        }
    }
}

request("PUT", "/" + INDEX, mapping)

df = spark.read.json("s3a://ham/haber/")

df = df.filter(
    F.col("haber_id").isNotNull() &
    (F.trim(F.col("haber_id")) != "") &
    F.to_timestamp("olay_zamani").isNotNull() &
    F.col("baslik").isNotNull() &
    (F.trim(F.col("baslik")) != "") &
    F.col("metin").isNotNull() &
    (F.trim(F.col("metin")) != "")
)

df = df.select(
    "haber_id", "olay_zamani", "kaynak",
    "kategori", "baslik", "metin"
).limit(12000).dropDuplicates(["haber_id"]).limit(10000)

for field in ["kaynak", "kategori"]:
    df = df.withColumn(
        field,
        F.when(
            F.col(field).isNull() |
            (F.trim(F.col(field)) == ""),
            "bilinmiyor"
        ).otherwise(F.trim(F.col(field)))
    )

records = df.collect()

indexed = 0
errors = 0

for start in range(0, len(records), 500):
    lines = []

    for row in records[start:start + 500]:
        doc = row.asDict()

        lines.append(json.dumps({
            "index": {
                "_index": INDEX,
                "_id": doc["haber_id"]
            }
        }))

        lines.append(json.dumps(doc, ensure_ascii=False))

    result = request(
        "POST",
        "/_bulk",
        "\n".join(lines) + "\n",
        bulk=True
    )

    for item in result["items"]:
        if item["index"]["status"] < 300:
            indexed += 1
        else:
            errors += 1

request("POST", "/" + INDEX + "/_refresh")

print("\n===== INDEX SONUCLARI =====")
print("Basarili kayit:", indexed)
print("Hatali kayit:", errors)
print("Index kayit sayisi:",
      request("GET", "/" + INDEX + "/_count")["count"])

print("\n===== ANALYZER KARSILASTIRMASI =====")

sample = "ihracat ihracattaki ihracatların ihracatımızdan"

for analyzer in ["standard", "turkish", "haber_turkce"]:
    result = request(
        "POST",
        "/" + INDEX + "/_analyze",
        {"analyzer": analyzer, "text": sample}
    )

    tokens = [t["token"] for t in result["tokens"]]

    print(analyzer, ":", json.dumps(
        tokens, ensure_ascii=True
    ))

print("\n===== METIN ARAMA KARSILASTIRMASI =====")

for query_text in ["ihracat", "ihracatımızdan"]:
    print("Sorgu:", json.dumps(query_text, ensure_ascii=True))
    for field in ["metin", "metin.standard"]:
        result = request(
            "POST",
            "/" + INDEX + "/_search",
            {
                "track_total_hits": True,
                "size": 3,
                "query": {
                   "match": {field: query_text}
                }
            }
        )


        print("Alan:", field)
        print("Eslesen haber:", result["hits"]["total"]["value"])

        for hit in result["hits"]["hits"]:
            print(
                "Skor:", hit["_score"],
                "Baslik:", json.dumps(
                    hit["_source"]["baslik"],
                    ensure_ascii=True
                )
            )

print("\n===== KAYNAK BAZINDA AGGREGATION =====")

result = request(
    "POST",
    "/" + INDEX + "/_search",
    {
        "size": 0,
        "aggs": {
            "kaynak_dagilimi": {
                "terms": {
                    "field": "kaynak",
                    "size": 20
                }
            }
        }
    }
)

for bucket in result["aggregations"]["kaynak_dagilimi"]["buckets"]:
    print(bucket["key"], ":", bucket["doc_count"])

print("\nZ9 DENEYI TAMAMLANDI")

spark.stop()