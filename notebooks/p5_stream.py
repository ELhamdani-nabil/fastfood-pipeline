"""Partie 5 : Structured Streaming depuis Kafka.

Lancer le producteur : python producer.py --mode kafka --rate 20
Puis :  python3 p5_stream.py --only console      (captures des micro-batchs)
        python3 p5_stream.py --only watermark    (watermark et evenements en retard)
        python3 p5_stream.py                     (tout en parallele)
"""
import argparse
import time
from pyspark.sql import functions as F
from common import get_spark, BASE
from stream_logic import parse_orders

ap = argparse.ArgumentParser()
ap.add_argument("--only", default="all", choices=["all", "console", "bronze", "counts", "watermark"])
ap.add_argument("--offsets", default="latest", choices=["latest", "earliest"])
ap.add_argument("--run", default="main", help="suffixe des checkpoints et du dossier Bronze (changer pour repartir de zero)")
ap.add_argument("--topic", default="orders")
args = ap.parse_args()

spark = get_spark("p5_stream")
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")
CK = f"{BASE}/checkpoints/p5_{args.run}"
SUF = "" if args.run == "main" else "_" + args.run


def want(name):
    return args.only in ("all", name)


# 1. Lecture du topic Kafka (table infinie)
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", args.topic)
       .option("startingOffsets", args.offsets)
       .option("failOnDataLoss", "false")
       .option("groupIdPrefix", "fastfood-p5")
       .load())

# 2. JSON -> colonnes typees avec le schema de la Partie 3
orders = parse_orders(raw)
queries = {}

# 3. Sink console (append) : micro-batchs toutes les 10 s
if want("console"):
    queries["console"] = (orders.select("order_id", "city", "status", "amount_mad", "event_time")
                          .writeStream.format("console").outputMode("append")
                          .option("truncate", False).option("numRows", 15)
                          .trigger(processingTime="10 seconds").queryName("console").start())

# 4. Bronze : flux brut en JSON (valeur Kafka telle quelle + partition/offset), checkpoint dedie
if want("bronze"):
    bronze = raw.select(F.col("value").cast("string").alias("raw_value"),
                        F.col("partition"), F.col("offset"), F.col("timestamp").alias("kafka_ts"))
    queries["bronze"] = (bronze.writeStream.format("json").outputMode("append")
                         .option("path", f"{BASE}/bronze/orders_raw{SUF}/")
                         .option("checkpointLocation", f"{CK}/bronze")
                         .trigger(processingTime="30 seconds").queryName("bronze").start())

# 5. Nombre de commandes par ville et statut (mode complete)
if want("counts"):
    counts = orders.groupBy("city", "status").count().orderBy("city", "status")
    queries["counts"] = (counts.writeStream.format("console").outputMode("complete")
                         .option("truncate", False).option("numRows", 20)
                         .trigger(processingTime="15 seconds").queryName("counts").start())

# 6. Watermark de 10 minutes + comptage par fenetre de 10 minutes et par ville (mode update)
if want("watermark"):
    wm = (orders.withWatermark("event_time", "10 minutes")
          .groupBy(F.window("event_time", "10 minutes"), "city").count())
    queries["watermark"] = (wm.writeStream.format("console").outputMode("update")
                            .option("truncate", False).option("numRows", 30)
                            .trigger(processingTime="15 seconds").queryName("watermark").start())


_last = {"id": -1}


def show_wm(q):
    """Affiche une ligne par micro-batch (meme ceux survenus entre deux affichages)."""
    for p in q.recentProgress:
        if p.get("batchId", -1) <= _last["id"]:
            continue
        _last["id"] = p["batchId"]
        ops = p.get("stateOperators") or [{}]
        print("[WATERMARK] batch=%s eventTime=%s lignes=%s etat=%s rejetees_par_watermark=%s" % (
            p.get("batchId"), p.get("eventTime"), p.get("numInputRows"),
            ops[0].get("numRowsTotal"), ops[0].get("numRowsDroppedByWatermark")), flush=True)


print("Requetes actives :", list(queries), "(Ctrl+C pour arreter)", flush=True)
try:
    while any(q.isActive for q in queries.values()):
        time.sleep(30)
        if "watermark" in queries:
            show_wm(queries["watermark"])
except KeyboardInterrupt:
    print("Arret demande...")
finally:
    for name, q in queries.items():
        if q.exception():
            print("Erreur dans", name, ":", q.exception())
        q.stop()
    spark.stop()
