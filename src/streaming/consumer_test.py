"""
US11 - Consommateur de test : relit le topic depuis le début et vérifie ce qui est arrivé.

Vérifie : nombre de messages, répartition par partition, et que chaque bloc
se trouve dans une seule partition (garantie d'ordre par clé).

    python src/streaming/consumer_test.py
"""

import argparse
import time
from collections import Counter, defaultdict

from confluent_kafka import Consumer


def main():
    p = argparse.ArgumentParser(description="Relit un topic Kafka et affiche un bilan.")
    p.add_argument("--topic", default="logs-raw")
    p.add_argument("--serveur", default="localhost:9092")
    p.add_argument("--afficher", type=int, default=3, help="nombre de messages à afficher en entier")
    p.add_argument("--attente", type=float, default=10.0, help="arrêt après N secondes sans nouveau message")
    args = p.parse_args()

    consommateur = Consumer({
        "bootstrap.servers": args.serveur,
        "group.id": f"test-{int(time.time())}",   # nouveau groupe = relecture depuis le début
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,               # on ne pose pas de marque-page : simple lecture
    })
    consommateur.subscribe([args.topic])

    total = 0
    par_partition = Counter()
    partitions_du_bloc = defaultdict(set)
    dernier_message = time.perf_counter()

    try:
        while time.perf_counter() - dernier_message < args.attente:
            msg = consommateur.poll(1.0)           # attend un message pendant au plus 1 seconde
            if msg is None:
                continue
            if msg.error():
                print("Erreur :", msg.error())
                continue
            dernier_message = time.perf_counter()
            total += 1
            par_partition[msg.partition()] += 1
            cle = msg.key().decode() if msg.key() else None
            if cle:
                partitions_du_bloc[cle].add(msg.partition())
            if total <= args.afficher:
                print(f"[partition {msg.partition()} | position {msg.offset()}] clé = {cle}")
                print(f"    {msg.value().decode()[:130]}")
    finally:
        consommateur.close()

    blocs_eclates = sum(1 for parts in partitions_du_bloc.values() if len(parts) > 1)
    print(f"\nMessages lus      : {total:,}")
    print(f"Par partition     : {dict(sorted(par_partition.items()))}")
    print(f"Blocs distincts   : {len(partitions_du_bloc):,}")
    print(f"Blocs éclatés sur plusieurs partitions : {blocs_eclates}  (attendu : 0)")


if __name__ == "__main__":
    main()