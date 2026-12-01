"""
US11 - Producteur Kafka : rejoue un fichier de logs dans le topic logs-raw, à débit réglable.

Exemples :
    python src/streaming/producer.py                               # échantillon, 1000 lignes/s
    python src/streaming/producer.py --debit 5000 --max 50000
    python src/streaming/producer.py --fichier data/raw/HDFS.log --debit 20000

Chaque message : clé = identifiant de bloc (toutes les lignes d'un bloc vont dans la même partition,
dans l'ordre), valeur = la ligne de log brute.
"""

import argparse
import re
import time
from pathlib import Path

from confluent_kafka import Producer

RACINE = Path(__file__).resolve().parents[2]
BLOC = re.compile(r"blk_-?\d+")


def lire_arguments():
    p = argparse.ArgumentParser(description="Rejoue un fichier de logs dans Kafka.")
    p.add_argument("--fichier", default=str(RACINE / "data" / "sample" / "HDFS_100k.log"))
    p.add_argument("--topic", default="logs-raw")
    p.add_argument("--serveur", default="localhost:9092", help="adresse de Kafka vue depuis le PC")
    p.add_argument("--debit", type=float, default=1000, help="lignes par seconde (0 = sans limite)")
    p.add_argument("--max", type=int, default=0, help="nombre maximum de lignes (0 = tout le fichier)")
    return p.parse_args()


def main():
    args = lire_arguments()
    producteur = Producer({"bootstrap.servers": args.serveur, "linger.ms": 20})
    erreurs = []

    def rapport(err, msg):
        """Appelée par Kafka pour chaque message : on ne garde que les erreurs."""
        if err is not None:
            erreurs.append(str(err))

    print(f"Envoi de {args.fichier} vers le topic '{args.topic}' à {args.debit:.0f} lignes/s...")
    debut = time.perf_counter()
    envoyes = 0
    with open(args.fichier, encoding="utf-8", errors="replace") as f:
        for ligne in f:
            ligne = ligne.rstrip("\r\n")
            bloc = BLOC.search(ligne)
            producteur.produce(args.topic, key=bloc.group(0) if bloc else None,
                               value=ligne, callback=rapport)
            envoyes += 1
            producteur.poll(0)   # traite les accusés de réception en attente

            # Régulation du débit : si on est en avance sur le rythme voulu, on attend.
            if args.debit > 0:
                en_avance = debut + envoyes / args.debit - time.perf_counter()
                if en_avance > 0.005:
                    time.sleep(en_avance)

            if envoyes % 10_000 == 0:
                print(f"  {envoyes:>9,} lignes envoyées ({envoyes / (time.perf_counter() - debut):,.0f} lignes/s)")
            if args.max and envoyes >= args.max:
                break

    producteur.flush()   # attend que tous les messages soient réellement partis
    duree = time.perf_counter() - debut
    print(f"\nTerminé : {envoyes:,} lignes en {duree:.1f} s ({envoyes / duree:,.0f} lignes/s), "
          f"{len(erreurs)} erreur(s)")
    if erreurs:
        print("Première erreur :", erreurs[0])


if __name__ == "__main__":
    main()