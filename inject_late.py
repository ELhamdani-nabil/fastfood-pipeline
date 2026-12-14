"""Injecte des evenements en retard dans Kafka pour illustrer le watermark (Partie 5).

Exemples (producteur normal en cours d'execution) :
  python inject_late.py --minutes 8     # retard < watermark (10 min) : doit etre pris en compte
  python inject_late.py --minutes 15    # retard > watermark : rejete si sa fenetre est deja fermee
  python inject_late.py --minutes 25    # tres en retard : rejete a coup sur
Les evenements portent city = LATE-<minutes>MIN pour etre reperables dans la console.
"""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone

ap = argparse.ArgumentParser()
ap.add_argument("--minutes", type=float, required=True)
ap.add_argument("--count", type=int, default=3)
ap.add_argument("--bootstrap", default="localhost:29092")
ap.add_argument("--topic", default="orders")
args = ap.parse_args()

from kafka import KafkaProducer
prod = KafkaProducer(bootstrap_servers=args.bootstrap, key_serializer=lambda k: k.encode(),
                     value_serializer=lambda v: json.dumps(v).encode())
et = datetime.now(timezone.utc) - timedelta(minutes=args.minutes)
tag = "LATE-%gMIN" % args.minutes
for i in range(args.count):
    ev = {"order_id": "ORD-%s-%d-%d" % (tag, int(time.time()), i), "restaurant_id": "R-001",
          "customer_id": "C-99999", "city": tag, "status": "CREATED", "amount_mad": 100.0,
          "items_count": 2, "distance_km": 3.0, "courier_id": "L-TEST-01",
          "event_time": et.strftime("%Y-%m-%dT%H:%M:%SZ")}
    prod.send(args.topic, key=ev["order_id"], value=ev)
prod.flush()
print("%d evenements envoyes avec event_time=%s (retard de %g min), city=%s" % (
    args.count, et.strftime("%H:%M:%S"), args.minutes, tag))
