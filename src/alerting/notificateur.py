"""
US19 - Notificateur : lit le topic Kafka alertes-hdfs et prévient l'opérateur.

Chaque alerte est affichée dans la console et ajoutée à results/alertes.jsonl.
Si la variable d'environnement ALERTE_WEBHOOK contient l'URL d'un webhook (Slack, Discord, Teams),
l'alerte y est aussi envoyée.

Lancement (sur le PC) : python src/alerting/notificateur.py
"""
import json
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer

RACINE = Path(__file__).resolve().parents[2]
JOURNAL = RACINE / "results" / "alertes.jsonl"
WEBHOOK = os.environ.get("ALERTE_WEBHOOK")
SYMBOLE = {"CRITIQUE": "🔴 CRITIQUE    ", "A_SURVEILLER": "🟠 À SURVEILLER"}


def envoyer_webhook(texte):
    """Envoi facultatif vers un webhook ; une panne du canal ne doit pas arrêter le notificateur."""
    try:
        requete = urllib.request.Request(WEBHOOK, data=json.dumps({"text": texte, "content": texte}).encode(),
                                         headers={"Content-Type": "application/json"})
        urllib.request.urlopen(requete, timeout=5)
    except Exception as erreur:
        print(f"   (webhook indisponible : {erreur})")


def main():
    consommateur = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "notificateur",            # groupe fixe : on reprend là où on s'était arrêté
        "auto.offset.reset": "earliest",
    })
    consommateur.subscribe(["alertes-hdfs"])
    print(f"Notificateur démarré (webhook : {'oui' if WEBHOOK else 'non'}). Ctrl + C pour arrêter.\n")
    compteur = {"CRITIQUE": 0, "A_SURVEILLER": 0}
    try:
        with JOURNAL.open("a", encoding="utf-8") as journal:
            while True:
                message = consommateur.poll(1.0)
                if message is None or message.error():
                    continue
                alerte = json.loads(message.value())
                compteur[alerte["criticite"]] += 1
                texte = (f"{SYMBOLE[alerte['criticite']]}  {alerte['bloc']}  (session {alerte['session']}, "
                         f"{alerte['n_lignes']} lignes, {alerte['n_warn']} WARN, {alerte['n_alertes']} exceptions, "
                         f"score {alerte['score']:.3f}, log {alerte['decision']})")
                print(texte)
                alerte["recue_le"] = datetime.now(timezone.utc).isoformat()
                journal.write(json.dumps(alerte, ensure_ascii=False) + "\n")
                journal.flush()
                if WEBHOOK:
                    envoyer_webhook(texte)
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()
        print(f"\nAlertes reçues : {compteur['CRITIQUE']} critiques, {compteur['A_SURVEILLER']} à surveiller")


if __name__ == "__main__":
    main()