"""Partie 6 : pipeline de production Spark-Kafka (Silver, Gold Delta, fenetres).

Exemples :
  python3 p6_prod.py                      # tout : silver + gold + sliding + session
  python3 p6_prod.py --only silver        # une seule requete
  python3 p6_prod.py --watermark "2 minutes"   # fenetres fermees plus vite (tests)
Le checkpoint est derive de --run : relancer avec le MEME --run reprend a l'offset sauvegarde.
"""
import argparse
import time
from common import get_spark, BASE
from schemas import resto_schema
from stream_logic import (parse_orders, dedup, enrich, kpi_tumbling, kpi_sliding, courier_sessions)

ap = argparse.ArgumentParser()
ap.add_argument("--only", default="all", choices=["all", "silver", "gold", "sliding", "session"])
ap.add_argument("--offsets", default="latest", choices=["earliest", "latest"], help="utilise seulement au 1er demarrage")
ap.add_argument("--topic", default="orders")
ap.add_argument("--max-offsets", type=int, default=0,
                help="limite de messages par micro-batch (0 = illimite) ; utile pour rattraper un gros retard")
ap.add_argument("--watermark", default="10 minutes")
ap.add_argument("--dedup", default="within", choices=["within", "classic"])
ap.add_argument("--trigger", default="30 seconds")
ap.add_argument("--gold-format", default="delta", choices=["delta", "parquet"])
ap.add_argument("--run", default="main", help="suffixe des checkpoints ET des dossiers de sortie (main = dossiers officiels)")
ap.add_argument("--duration", type=int, default=0, help="arret automatique apres N secondes (0 = jamais)")
args = ap.parse_args()

spark = get_spark("p6_prod")
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")    # ne pas changer entre deux demarrages
CK = f"{BASE}/checkpoints/p6_{args.run}"
SUF = "" if args.run == "main" else "_" + args.run     # evite de melanger tests et donnees officielles
SILVER = f"{BASE}/silver/orders_clean{SUF}/"
GOLD = f"{BASE}/gold/kpi_city_10min{SUF}/"
SLIDING = f"{BASE}/gold/cancel_rate_sliding{SUF}/"
SESSIONS = f"{BASE}/gold/courier_sessions{SUF}/"


def want(name):
    return args.only in ("all", name)


def source():
    """Flux Kafka -> colonnes typees -> watermark + dedoublonnage."""
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", args.topic)
              .option("startingOffsets", args.offsets)     # 1er demarrage uniquement
              .option("failOnDataLoss", "true")
              .option("groupIdPrefix", "fastfood-p6"))
    if args.max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets)
    raw = reader.load()
    return dedup(parse_orders(raw), args.watermark, args.dedup)


# Referentiel statique (jointure stream-statique)
restos = (spark.read.schema(resto_schema).option("multiLine", True)
          .json(f"{BASE}/bronze/restaurants.json")
          .select("restaurant_id", "category", "name").withColumnRenamed("name", "resto_name"))


def writer(df, fmt, path, name, partition_by=None):
    w = (df.writeStream.format(fmt).outputMode("append").queryName(name)
         .option("checkpointLocation", f"{CK}/{name}")
         .trigger(processingTime=args.trigger))
    if partition_by:
        w = w.partitionBy(*partition_by)
    return w.start(path)


queries = {}
if want("silver"):      # Silver : dedoublonne + enrichi, Parquet partitionne par ville et date
    queries["silver"] = writer(enrich(source(), restos), "parquet", SILVER, "silver", ["city", "date"])
if want("gold"):        # Gold : KPI tumbling 10 min, Delta Lake
    queries["gold"] = writer(kpi_tumbling(source()), args.gold_format, GOLD, "gold")
if want("sliding"):     # Taux d'annulation, fenetre glissante 10 min / 5 min
    queries["sliding"] = writer(kpi_sliding(source()), "parquet", SLIDING, "sliding")
if want("session"):     # Sessions de travail des livreurs
    queries["session"] = writer(courier_sessions(source()), "parquet", SESSIONS, "session")


def show(name, q):
    p = q.lastProgress
    if not p:
        return
    src = (p.get("sources") or [{}])[0]
    ops = p.get("stateOperators") or [{}]
    print("[%s] batch=%s lignes=%s start=%s end=%s watermark=%s rejetees=%s" % (
        name, p.get("batchId"), p.get("numInputRows"), src.get("startOffset"), src.get("endOffset"),
        (p.get("eventTime") or {}).get("watermark"), ops[0].get("numRowsDroppedByWatermark")), flush=True)


print("Requetes actives :", list(queries), "| checkpoint :", CK, flush=True)
t0 = time.time()
try:
    while any(q.isActive for q in queries.values()):
        time.sleep(30)
        for name, q in queries.items():
            show(name, q)
        if args.duration and time.time() - t0 > args.duration:
            print("Duree atteinte, arret.")
            break
except KeyboardInterrupt:
    print("Arret demande...")
finally:
    for name, q in queries.items():
        if q.exception():
            print("Erreur dans", name, ":", q.exception())
        q.stop()
    spark.stop()
