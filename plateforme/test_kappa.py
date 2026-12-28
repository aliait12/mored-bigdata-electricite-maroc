"""Tests Kappa : rejeu depuis Kafka, puis reprise apres une panne.

Usage :  py plateforme\\test_kappa.py --run 20261221_125421      (Docker Desktop ouvert)

Le run doit venir de `py plateforme\\ingerer_bronze_v2.py` : ses messages sont dans Kafka (conservation illimitee).
Ce test ne supprime que les couches Bronze, Silver, Quarantaine et Gold DE CE RUN, qu'il sait reconstruire.

1. REFERENCE : chaine complete Bronze -> Silver -> Gold, empreinte de chaque couche.
2. REJEU     : suppression des quatre couches et du checkpoint, reconstruction depuis Kafka seul,
               empreintes identiques a la reference.
3. PANNE     : Bronze est interrompu en plein ecriture (docker kill), Kafka est redemarre, Bronze reprend
               avec le meme checkpoint ; resultat identique a la reference, sans doublon.
Bibliotheque standard uniquement.
"""
import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

ICI = Path(__file__).resolve().parent
sys.path.insert(0, str(ICI))
from ingerer_bronze_v2 import messages_par_topic     # noqa: E402  (lit les positions des topics Kafka)

COMPOSE = ["docker", "compose", "-f", str(ICI / "docker-compose.yml"), "--profile", "bronze", "--profile", "silver"]
CONTENEUR = "kappa-bronze"


def compose(*args, delai=1800, verifier=True):
    r = subprocess.run(COMPOSE + list(args), capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=delai)
    if r.returncode and verifier:
        print(r.stdout[-3000:], r.stderr[-3000:], sep="\n")
        sys.exit(f"echec : docker compose {' '.join(args[:4])} (code {r.returncode})")
    return r


def etape(nom, *args, **kw):
    debut = time.time()
    print(f"> {nom}", flush=True)
    sortie = compose(*args, **kw)
    print(f"  fait en {time.time() - debut:.0f} s", flush=True)
    return sortie.stdout


def bronze(run):
    return etape("Bronze depuis Kafka", "run", "--rm", "-T", "spark", "/work/spark/bronze_v2.py", run)


def silver_gold(run):
    etape("Silver", "run", "--rm", "-T", "silver", "/work/spark/silver.py", run)
    etape("Gold", "run", "--rm", "-T", "silver", "/work/spark/gold.py", run)


def purger(run, bronze_seulement=False):
    """Supprime les couches de CE run (le motif du run_id est verifie, les chemins sont fixes)."""
    chemins = [f"/lake/bronze/mored_v2/{run}", f"/lake/checkpoints/bronze_v2/{run}"]
    if not bronze_seulement:
        chemins += [f"/lake/silver/mored_v2/{run}", f"/lake/quarantaine/mored_v2/{run}",
                    f"/lake/gold/mored_v2/{run}"]
    etape("suppression des couches du run", "run", "--rm", "-T", "--entrypoint", "rm", "silver", "-rf", *chemins)


def empreinte(run):
    sortie = compose("run", "--rm", "-T", "silver", "/work/spark/kappa_empreinte.py", run).stdout
    ligne = next(l for l in sortie.splitlines() if l.startswith("EMPREINTE "))
    return json.loads(ligne[len("EMPREINTE "):])


TOLERANCE = 1e-9      # relative, sur la somme de chaque colonne a virgule (bruit de calcul : environ 1e-15)


def meme_couche(a, b):
    if a is None or b is None:
        return a is b
    if a["lignes"] != b["lignes"] or a["crc"] != b["crc"] or a["sommes"].keys() != b["sommes"].keys():
        return False
    return all(abs(a["sommes"][c] - b["sommes"][c]) <= TOLERANCE * max(1.0, abs(a["sommes"][c]))
               for c in a["sommes"] if a["sommes"][c] is not None and b["sommes"][c] is not None)


def comparer(titre, reference, autre):
    ecarts = [c for c in reference if not meme_couche(reference[c], autre.get(c))]
    for c, v in reference.items():
        etat = "identique" if c not in ecarts else f"DIFFERENT ({v} -> {autre.get(c)})"
        print(f"  {c:15s} {etat}")
    print(f"RESULTAT {titre} : {'IDENTIQUE a la reference' if not ecarts else 'ECART sur ' + ', '.join(ecarts)}",
          flush=True)
    return not ecarts


def panne(run, delai):
    """Lance Bronze, le tue apres `delai` secondes ; renvoie le nombre de lignes deja ecrites."""
    subprocess.run(["docker", "rm", "-f", CONTENEUR], capture_output=True)
    proc = subprocess.Popen(COMPOSE + ["run", "--rm", "-T", "--name", CONTENEUR, "spark",
                                       "/work/spark/bronze_v2.py", run],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(delai)
    subprocess.run(["docker", "kill", CONTENEUR], capture_output=True)
    proc.wait(timeout=120)
    subprocess.run(["docker", "rm", "-f", CONTENEUR], capture_output=True)
    return empreinte(run)["bronze"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True, help="run_id d'une ingestion deja faite (AAAAMMJJ_HHMMSS)")
    parser.add_argument("--delai-panne", type=int, default=35, help="secondes avant l'arret brutal de Bronze")
    args = parser.parse_args()
    run = args.run
    if not re.fullmatch(r"\d{8}_\d{6}", run):
        sys.exit("run_id invalide : attendu AAAAMMJJ_HHMMSS")
    debut = time.time()

    compose("up", "-d", "--wait", "kafka", delai=240)
    total = sum(messages_par_topic(run).values())
    if total == 0:
        sys.exit(f"aucun message dans Kafka pour le run {run} : relancer ingerer_bronze_v2.py")
    print(f"Kafka contient {total} messages pour le run {run}", flush=True)

    # ---------- 1. reference ----------
    print("\n== 1. REFERENCE ==", flush=True)
    purger(run)
    bronze(run)
    silver_gold(run)
    ref = empreinte(run)
    if ref["bronze"]["lignes"] != total:
        sys.exit(f"Bronze ({ref['bronze']['lignes']}) different de Kafka ({total})")
    print(f"RESULTAT reference : Bronze={ref['bronze']['lignes']} Silver={ref['silver']['lignes']} "
          f"quarantaine={ref['quarantaine']['lignes']} horaire={ref['gold_horaire']['lignes']}", flush=True)

    # ---------- 2. rejeu ----------
    print("\n== 2. REJEU depuis Kafka seul ==", flush=True)
    t = time.time()
    purger(run)
    bronze(run)
    silver_gold(run)
    ok_rejeu = comparer("rejeu", ref, empreinte(run))
    print(f"RESULTAT duree du rejeu complet : {time.time() - t:.0f} s", flush=True)

    # ---------- 3. panne ----------
    print("\n== 3. PANNE pendant l'ecriture de Bronze ==", flush=True)
    delai, partiel = args.delai_panne, None
    for essai in range(1, 5):
        purger(run)
        etat = panne(run, delai)
        partiel = etat["lignes"] if etat else 0      # None : Bronze coupe avant sa premiere ecriture
        print(f"  essai {essai} : Bronze interrompu apres {delai} s avec {partiel} lignes sur {total}", flush=True)
        if 0 < partiel < total:
            break
        delai = delai + 10 if partiel == 0 else max(5, delai - 10)   # trop tot : attendre ; trop tard : couper plus tot
    else:
        sys.exit("impossible d'interrompre Bronze en plein ecriture (essayer --delai-panne)")
    print(f"RESULTAT panne : Bronze coupe avec {partiel}/{total} lignes ecrites", flush=True)

    etape("redemarrage de Kafka", "restart", "kafka")
    compose("up", "-d", "--wait", "kafka", delai=240)
    apres = sum(messages_par_topic(run).values())
    print(f"RESULTAT Kafka apres redemarrage : {apres}/{total} messages conserves", flush=True)

    bronze(run)                      # meme checkpoint : reprend la ou l'arret brutal l'a laisse
    silver_gold(run)
    fin = empreinte(run)
    ok_panne = comparer("reprise apres panne", ref, fin) and apres == total

    print(f"\n{'TEST KAPPA REUSSI' if ok_rejeu and ok_panne else 'TEST KAPPA ECHOUE'} "
          f"(run {run}) en {time.time() - debut:.0f} s", flush=True)
    sys.exit(0 if ok_rejeu and ok_panne else 1)


if __name__ == "__main__":
    main()
