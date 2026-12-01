"""
US06 / US07 - Parsing des logs HDFS bruts et extraction des templates avec Drain3.

Usage :
    python src/parsing/parse_drain3.py                      # échantillon de 100 000 lignes
    python src/parsing/parse_drain3.py data/raw/HDFS.log    # fichier complet

Sorties (ignorées par Git) :
    data/processed/<nom>_structured.csv : une ligne par log (champs + template_id)
    data/processed/<nom>_templates.csv  : templates trouvés et nombre d'occurrences
    models/drain3_state.bin             : état de Drain3, réutilisé en streaming
"""

import csv
import re
import sys
import time
from pathlib import Path

from drain3 import TemplateMiner
from drain3.file_persistence import FilePersistence
from drain3.masking import MaskingInstruction
from drain3.template_miner_config import TemplateMinerConfig

RACINE = Path(__file__).resolve().parents[2]
ENTREE = Path(sys.argv[1]) if len(sys.argv) > 1 else RACINE / "data" / "sample" / "HDFS_100k.log"
SORTIE = RACINE / "data" / "processed"
ETAT_DRAIN = RACINE / "models" / "drain3_state.bin"

# En-tête d'une ligne HDFS : date heure pid NIVEAU composant: message
ENTETE = re.compile(
    r"^(?P<date>\d{6}) (?P<heure>\d{6}) (?P<pid>\d+) (?P<niveau>[A-Z]+) (?P<composant>\S+?): (?P<message>.*)$"
)
# Mots qui signalent un problème, même quand Drain3 les noie dans un template normal
ALERTE = re.compile(r"exception|interrupted|error|fail|timeout|timed out|unexpected|reset by peer|cannot",
                    re.IGNORECASE)
BLOC = re.compile(r"blk_-?\d+")


def creer_miner():
    """Configure Drain3 : masquage des parties variables, similarité, profondeur de l'arbre."""
    config = TemplateMinerConfig()
    config.drain_sim_th = 0.4      # seuil de similarité pour rejoindre un groupe existant
    config.drain_depth = 4         # profondeur de l'arbre de Drain
    config.profiling_enabled = False
    config.masking_instructions = [
        MaskingInstruction(r"blk_-?\d+", "BLK"),                        # identifiants de bloc
        MaskingInstruction(r"/?\d{1,3}(\.\d{1,3}){3}(:\d+)?", "IP"),    # adresses IP et ports
        MaskingInstruction(r"(?<![A-Za-z_])-?\d+(?![A-Za-z_])", "NUM"), # nombres isolés
    ]
    ETAT_DRAIN.parent.mkdir(exist_ok=True)
    if ETAT_DRAIN.exists():
        ETAT_DRAIN.unlink()        # on repart de zéro : résultats reproductibles
    return TemplateMiner(FilePersistence(str(ETAT_DRAIN)), config)


def main():
    miner = creer_miner()
    SORTIE.mkdir(parents=True, exist_ok=True)
    nom = ENTREE.stem
    n_lignes = n_echecs = 0

    debut = time.perf_counter()
    with open(ENTREE, encoding="utf-8", errors="replace") as f_in, \
         open(SORTIE / f"{nom}_structured.csv", "w", newline="", encoding="utf-8") as f_out:
        ecrivain = csv.writer(f_out)
        ecrivain.writerow(["ligne", "date", "heure", "pid", "niveau", "composant", "bloc", "template_id", "alerte"])
        for n_lignes, ligne in enumerate(f_in, start=1):
            m = ENTETE.match(ligne.rstrip("\r\n"))
            if not m:
                n_echecs += 1
                continue
            resultat = miner.add_log_message(m["message"])
            bloc = BLOC.search(m["message"])
            alerte = 1 if ALERTE.search(m["message"]) else 0
            ecrivain.writerow([n_lignes, m["date"], m["heure"], m["pid"], m["niveau"],
                               m["composant"], bloc.group(0) if bloc else "", resultat["cluster_id"], alerte])
    duree = time.perf_counter() - debut
    miner.save_state("fin du parsing")

    # Liste des templates, du plus fréquent au plus rare
    clusters = sorted(miner.drain.clusters, key=lambda c: c.size, reverse=True)
    with open(SORTIE / f"{nom}_templates.csv", "w", newline="", encoding="utf-8") as f:
        ecrivain = csv.writer(f)
        ecrivain.writerow(["template_id", "occurrences", "template"])
        for c in clusters:
            ecrivain.writerow([c.cluster_id, c.size, c.get_template()])

    print(f"Lignes lues          : {n_lignes}")
    print(f"Lignes non reconnues : {n_echecs} ({n_echecs / n_lignes:.3%})")
    print(f"Templates trouvés    : {len(clusters)}")
    print(f"Durée                : {duree:.1f} s ({n_lignes / duree:,.0f} lignes/s)\n")
    print(f"{'id':>4} {'occurrences':>11}  template")
    for c in clusters:
        print(f"{c.cluster_id:>4} {c.size:>11}  {c.get_template()[:110]}")


if __name__ == "__main__":
    main()