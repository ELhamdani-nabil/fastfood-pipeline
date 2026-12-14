"""Transformations de streaming partagees par p5_stream.py et p6_prod.py."""
from pyspark.sql import functions as F
from schemas import order_schema

def distance_band():
    """Expression court (<2 km) / moyen (2 a 5 km) / long (>5 km) sans UDF.
    (fonction et non constante : F.col exige une SparkSession deja creee)"""
    return (F.when(F.col("distance_km") < 2, "court")
            .when(F.col("distance_km") <= 5, "moyen")
            .otherwise("long"))


def parse_orders(raw):
    """Colonne Kafka 'value' (JSON) -> colonnes typees (schema de la Partie 3)."""
    return (raw.select(F.from_json(F.col("value").cast("string"), order_schema).alias("o"))
            .select("o.*")
            .filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull()))


def dedup(orders, watermark="10 minutes", mode="within"):
    """Watermark + suppression des doublons (order_id, status).

    within  : dropDuplicatesWithinWatermark (Spark 3.5), l'etat est purge par le watermark
    classic : dropDuplicates avec event_time dans la cle (sinon l'etat ne serait jamais purge)
    """
    w = orders.withWatermark("event_time", watermark)
    if mode == "within":
        return w.dropDuplicatesWithinWatermark(["order_id", "status"])
    return w.dropDuplicates(["order_id", "status", "event_time"])


def enrich(df, restos):
    """Jointure stream-statique avec le referentiel + distance_band + date."""
    return (df.join(F.broadcast(restos), "restaurant_id", "left")
            .withColumn("distance_band", distance_band())
            .withColumn("date", F.to_date("event_time")))


def kpi_tumbling(df):
    """Fenetre tumbling 10 min par ville : commandes, livraisons, CA."""
    return (df.groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
            .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_orders"),
                 F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("nb_delivered"),
                 F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                .otherwise(0.0)), 2).alias("ca_mad"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "nb_orders", "nb_delivered", "ca_mad"))


def kpi_sliding(df):
    """Fenetre glissante 10 min / pas de 5 min par ville : taux d'annulation."""
    return (df.groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
            .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_created"),
                 F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_cancelled"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "nb_created", "nb_cancelled",
                    F.round(F.col("nb_cancelled") / F.col("nb_created"), 4).alias("cancel_rate")))


def courier_sessions(df):
    """Fenetre de session (inactivite de 5 min) par livreur : duree de la session de travail."""
    return (df.groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id")
            .agg(F.count("*").alias("nb_events"),
                 F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"))
            .select("courier_id", F.col("s.start").alias("session_start"),
                    F.col("s.end").alias("session_end"), "nb_events",
                    (F.unix_timestamp("last_event") - F.unix_timestamp("first_event"))
                    .alias("work_duration_s")))
