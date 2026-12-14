"""Lecture batch des resultats de la Partie 6 : qualite Silver, table Delta Gold, historique."""
import argparse
from pyspark.sql import functions as F
from common import get_spark, BASE

ap = argparse.ArgumentParser()
ap.add_argument("--run", default="main")
args = ap.parse_args()
SUF = "" if args.run == "main" else "_" + args.run

spark = get_spark("p6_read")
spark.sparkContext.setLogLevel("WARN")
SILVER = f"{BASE}/silver/orders_clean{SUF}/"
GOLD = f"{BASE}/gold/kpi_city_10min{SUF}/"

# --- Silver : comptage et controle des doublons (preuve d'exactly-once)
s = spark.read.parquet(SILVER)
total = s.count()
distincts = s.select("order_id", "status").distinct().count()
print("\n=== SILVER ===")
print("lignes :", total, "| couples (order_id, status) distincts :", distincts,
      "| doublons :", total - distincts)
s.groupBy("city").count().orderBy("city").show()
print("evenement le plus recent :", s.agg(F.max("event_time")).first()[0])

# --- Gold Delta : lecture batch + historique
print("\n=== GOLD (Delta) : KPI par fenetre de 10 minutes ===")
g = spark.read.format("delta").load(GOLD)
print("fenetres :", g.count())
g.orderBy(F.desc("window_start"), "city").show(20, truncate=False)
print("=== DESCRIBE HISTORY ===")
spark.sql("DESCRIBE HISTORY delta.`%s`" % GOLD).select(
    "version", "timestamp", "operation", "operationMetrics").show(20, truncate=False)

# --- Autres sorties
for name, path in [("taux d'annulation (glissante)", f"{BASE}/gold/cancel_rate_sliding{SUF}/"),
                   ("sessions des livreurs", f"{BASE}/gold/courier_sessions{SUF}/")]:
    try:
        d = spark.read.parquet(path)
        print("\n===", name, ":", d.count(), "lignes ===")
        d.show(8, truncate=False)
    except Exception as e:
        print("\n===", name, ": pas encore de donnees ===")
spark.stop()
