"""Test de bout en bout : fichier MORED -> Kafka -> Spark -> Delta Bronze.

Usage :  py plateforme\\test_bronze.py            (lance le test ; Docker Desktop doit etre ouvert)
         py plateforme\\test_bronze.py --a-blanc  (prepare les messages sans toucher a Docker)

Le rejeu par script sert seulement a ce test. Le cahier des charges demande une ingestion
avec Kafka Connect, Debezium ou NiFi : a ajouter ensuite.
Bibliotheque standard uniquement.
"""
import argparse
import csv
import hashlib
import itertools
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "data" / "mored" / "wp" / "APT1.csv"
COMPOSE = ["docker", "compose", "-f", str(HERE / "docker-compose.yml"), "--profile", "bronze"]


def build_messages(limit):
    """Valeurs conservees en texte, sans nettoyage (le nettoyage appartient a Silver)."""
    with SOURCE.open(newline="", encoding="utf-8-sig") as f:
        return [json.dumps({"file": SOURCE.name, "line": i, **row}, separators=(",", ":"))
                for i, row in enumerate(itertools.islice(csv.DictReader(f), limit), start=2)]


def compose(*args, data=None):
    print(">", "docker compose", " ".join(args), flush=True)
    subprocess.run(COMPOSE + list(args), input=data, check=True, timeout=900)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lignes", type=int, default=1000)
    parser.add_argument("--a-blanc", action="store_true")
    args = parser.parse_args()

    messages = build_messages(args.lignes)
    if not messages:
        sys.exit("Aucune ligne lue")
    digest = hashlib.sha256("\n".join(sorted(messages)).encode()).hexdigest()
    print(f"{len(messages)} messages prepares depuis {SOURCE.name}")
    if args.a_blanc:
        print("Exemple :", messages[0])
        return

    # identifiant unique : chaque test a son topic et sa table, rien n'est efface
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    topic = f"mored.test.{run_id}"
    compose("up", "-d", "--wait", "kafka")
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
            "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
            "kafka:9092", "--topic", topic, data=("\n".join(messages) + "\n").encode())

    check = ("run", "--rm", "-T", "spark", "/work/spark/verifier.py", run_id, str(len(messages)), digest)
    compose("run", "--rm", "-T", "spark", "/work/spark/bronze.py", topic, run_id)
    compose(*check)
    print("\nRelance avec le meme checkpoint : le nombre de lignes ne doit pas changer")
    compose("run", "--rm", "-T", "spark", "/work/spark/bronze.py", topic, run_id)
    compose(*check)
    print(f"\nTEST REUSSI (run {run_id}). Arreter Kafka : docker compose -f plateforme/docker-compose.yml "
          "--profile bronze stop")


if __name__ == "__main__":
    main()
