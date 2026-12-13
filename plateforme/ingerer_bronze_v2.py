"""MORED v2.0 -> Kafka Connect -> Kafka -> Spark -> Delta Bronze.

Usage :  py plateforme\\ingerer_bronze_v2.py [--logement 1]      (Docker Desktop ouvert)

Envoie tous les fichiers de mesures d'un logement WPILGT (un topic par fichier, ligne d'en-tete comprise :
Bronze garde tout, Silver triera). Bibliotheque standard uniquement.
"""
import argparse
import json
import re
import shutil
import subprocess
import sys
import time
import zipfile
import zlib
from datetime import datetime
from pathlib import Path

ICI = Path(__file__).resolve().parent
RACINE = ICI.parent
ARCHIVE = RACINE / "data" / "mored" / "v2" / "MORED-v2.0-core.zip"
ENTREE = RACINE / "data" / "mored" / "bronze_in"
CONF = ICI / "connect"
COMPOSE = ["docker", "compose", "-f", str(ICI / "docker-compose.yml"), "--profile", "bronze"]


def compose(*args, delai=600, silencieux=False):
    if not silencieux:
        print(">", "docker compose", " ".join(a if len(a) < 80 else a[:60] + "..." for a in args), flush=True)
    r = subprocess.run(COMPOSE + list(args), capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=delai)
    if r.returncode:
        print(r.stdout[-3000:], r.stderr[-3000:], sep="\n")
        sys.exit(f"echec : docker compose {args[0]} (code {r.returncode})")
    return r.stdout


def extraire(logement):
    motif = re.compile(rf"^MORED-v2\.0-core/WPILGT/Premises {logement}/([A-Za-z0-9_]+)\.csv$")
    ENTREE.mkdir(parents=True, exist_ok=True)
    fichiers = {}
    with zipfile.ZipFile(ARCHIVE) as z:
        for info in z.infolist():
            m = motif.match(info.filename)
            if not m or m.group(1) == "Events":
                continue
            # nom construit par nous : aucun chemin venu de l'archive
            dest = ENTREE / f"WPILGT__P{logement:02d}__{m.group(1)}.csv"
            with z.open(info) as src, dest.open("wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
            fichiers[m.group(1)] = dest
    return fichiers


def empreinte(chemin):
    n = somme = 0
    with chemin.open("rb") as f:
        for ligne in f:
            n += 1
            somme += zlib.crc32(ligne.rstrip(b"\r\n"))
    return n, somme


def configurer(run_id, logement, fichiers):
    CONF.mkdir(exist_ok=True)
    for ancien in CONF.glob("connecteur-*.properties"):
        ancien.unlink()      # fichiers generes par un lancement precedent
    (CONF / "worker.properties").write_text(
        "bootstrap.servers=kafka:9092\n"
        "key.converter=org.apache.kafka.connect.storage.StringConverter\n"
        "value.converter=org.apache.kafka.connect.storage.StringConverter\n"
        f"offset.storage.file.filename=/var/mored-offsets/{run_id}.offsets\n"
        "offset.flush.interval.ms=5000\n"
        "plugin.path=/opt/kafka/libs/connect-file-4.0.0.jar\n", encoding="ascii", newline="\n")
    topics = {}
    for i, (appareil, chemin) in enumerate(sorted(fichiers.items()), 1):
        topic = f"mored.v2.{run_id}.wpilgt.p{logement:02d}.{appareil.lower()}"
        topics[topic] = chemin
        (CONF / f"connecteur-{i:02d}.properties").write_text(
            f"name=mored-{run_id}-{i:02d}\n"
            "connector.class=org.apache.kafka.connect.file.FileStreamSourceConnector\n"
            "tasks.max=1\n"
            f"file=/data/in/{chemin.name}\n"
            f"topic={topic}\n"
            "batch.size=5000\n", encoding="ascii", newline="\n")
    return topics


def messages_par_topic(run_id):
    r = subprocess.run(COMPOSE + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                                  "--bootstrap-server", "kafka:9092", "--topic", rf"mored\.v2\.{run_id}\..*"],
                       capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=90)
    if r.returncode:
        if "Could not match any topic" in r.stdout + r.stderr:
            return {}       # Connect n'a pas encore cree de topic : on attend
        sys.exit(f"echec de kafka-get-offsets : {(r.stdout + r.stderr)[-1500:]}")
    return {l.split(":")[0]: int(l.split(":")[2]) for l in r.stdout.splitlines() if l.count(":") == 2}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--logement", type=int, default=1)
    args = parser.parse_args()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    debut = time.time()

    fichiers = extraire(args.logement)
    if not fichiers:
        sys.exit("aucun fichier pour ce logement")
    topics = configurer(run_id, args.logement, fichiers)
    attendu = {t: empreinte(c) for t, c in topics.items()}
    total = sum(n for n, _ in attendu.values())
    print(f"{len(fichiers)} fichiers, {total} lignes a envoyer (run {run_id})", flush=True)

    compose("up", "-d", "--wait", "kafka", delai=240)
    t = time.time()
    compose("up", "-d", "--force-recreate", "connect", delai=240)
    recus, affiche = 0, time.time()
    while time.time() - t < 900:
        recus = sum(messages_par_topic(run_id).values())
        if recus >= total:
            break
        if "connect" not in compose("ps", "--status", "running", "--services", delai=60, silencieux=True):
            print(compose("logs", "--tail", "30", "connect", delai=60))
            sys.exit("Kafka Connect s'est arrete")
        if time.time() - affiche > 20:
            print(f"  ... {recus}/{total} messages", flush=True)
            affiche = time.time()
        time.sleep(5)
    if recus != total:
        print(compose("logs", "--tail", "30", "connect", delai=60))
        sys.exit(f"ingestion incomplete ou en trop : {recus}/{total}")
    print(f"RESULTAT ingestion : {recus} messages dans Kafka en {time.time() - t:.0f} s", flush=True)
    compose("stop", "connect", delai=120)

    bronze = ("run", "--rm", "-T", "spark", "/work/spark/bronze_v2.py", run_id)
    verif = ("run", "--rm", "-T", "spark", "/work/spark/verifier_v2.py", run_id, json.dumps(attendu))
    for passage in ("premiere ecriture", "relance avec le meme checkpoint"):
        t = time.time()
        compose(*bronze, delai=1500)
        sortie = compose(*verif, delai=900)
        ligne = next(l for l in sortie.splitlines() if l.startswith("RESULTAT"))
        print(f"{ligne}  [{passage}, {time.time() - t:.0f} s]", flush=True)
    print(f"TEST REUSSI (run {run_id}) en {time.time() - debut:.0f} s", flush=True)


if __name__ == "__main__":
    main()
