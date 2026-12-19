"""Test CDC de bout en bout : PostgreSQL (clients fictifs) -> Debezium -> Kafka -> Spark -> Delta Bronze.

Usage :  py plateforme\\tester_cdc.py          (Docker Desktop ouvert)

1. demarre Kafka, PostgreSQL et Kafka Connect avec Debezium ;
2. declare le connecteur (fichier plateforme/cdc/clients-cdc.json) ;
3. fait un INSERT, un UPDATE et un DELETE sur un client de test ;
4. attend les trois messages dans Kafka, les copie dans Bronze avec Spark, puis verifie Bronze.
Le mot de passe de la base est cree au premier lancement dans plateforme/.env (ignore par Git).
Bibliotheque standard uniquement.
"""
import json
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

ICI = Path(__file__).resolve().parent
ENV = ICI / ".env"
COMPOSE = ["docker", "compose", "-f", str(ICI / "docker-compose.yml"), "--profile", "cdc"]
REST = "http://localhost:8083"
CONNECTEUR = "clients-cdc"
TOPIC = "cdc.public.clients"


def compose(*args, delai=600, silencieux=False, verifier=True):
    if not silencieux:
        print(">", "docker compose", " ".join(a if len(a) < 80 else a[:60] + "..." for a in args), flush=True)
    r = subprocess.run(COMPOSE + list(args), capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=delai)
    if r.returncode and verifier:
        print(r.stdout[-3000:], r.stderr[-3000:], sep="\n")
        sys.exit(f"echec : docker compose {args[0]} (code {r.returncode})")
    return r.stdout


def mot_de_passe():
    """Cree plateforme/.env avec un mot de passe aleatoire s'il n'existe pas encore."""
    lignes = ENV.read_text(encoding="utf-8").splitlines() if ENV.exists() else []
    if not any(l.startswith("CDC_DB_PASSWORD=") for l in lignes):
        lignes.append(f"CDC_DB_PASSWORD={secrets.token_urlsafe(18)}")
        ENV.write_text("\n".join(lignes) + "\n", encoding="utf-8")
        print("mot de passe de la base cree dans plateforme/.env", flush=True)


def rest(methode, chemin, corps=None):
    donnees = None if corps is None else json.dumps(corps).encode()
    req = urllib.request.Request(REST + chemin, data=donnees, method=methode,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"null")


def attendre(condition, message, delai=300):
    debut = time.time()
    while time.time() - debut < delai:
        try:
            if condition():
                return
        except (urllib.error.URLError, ConnectionError, OSError):
            pass
        time.sleep(3)
    print(compose("logs", "--tail", "40", "connect-cdc", delai=60, verifier=False))
    sys.exit(f"echec : {message}")


def connecteur_actif():
    etat = rest("GET", f"/connectors/{CONNECTEUR}/status")
    taches = etat.get("tasks", [])
    for t in taches:
        if t["state"] == "FAILED":
            print(t.get("trace", "")[:3000])
            sys.exit("le connecteur Debezium a echoue (voir ci-dessus)")
    return etat["connector"]["state"] == "RUNNING" and taches and all(t["state"] == "RUNNING" for t in taches)


def sql(requete):
    return compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "mored", "-d", "clients",
                   "-c", requete, delai=60)


def messages_du_test(email):
    sortie = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                     "--bootstrap-server", "kafka:9092", "--topic", TOPIC, "--from-beginning",
                     "--timeout-ms", "8000", delai=120, silencieux=True, verifier=False)
    return [json.loads(l) for l in sortie.splitlines() if email in l]


def main():
    debut = time.time()
    mot_de_passe()
    compose("up", "-d", "--build", "--wait", "kafka", "postgres", delai=600)
    compose("up", "-d", "--build", "connect-cdc", delai=900)
    attendre(lambda: rest("GET", "/connectors") is not None, "l'API de Kafka Connect ne repond pas", 300)

    config = json.loads((ICI / "cdc" / "clients-cdc.json").read_text(encoding="utf-8"))
    rest("PUT", f"/connectors/{CONNECTEUR}/config", config)     # cree ou met a jour : relancable
    attendre(connecteur_actif, "le connecteur Debezium n'est pas passe a RUNNING", 300)
    print("RESULTAT connecteur Debezium : RUNNING", flush=True)

    email = f"test.{datetime.now():%Y%m%d%H%M%S}@exemple.invalid"
    sql("INSERT INTO clients (nom, prenom, ville, email, type_contrat, puissance_kva) "
        f"VALUES ('Fictif', 'Test', 'Rabat', '{email}', 'residentiel', 6)")
    sql(f"UPDATE clients SET ville = 'Marrakech', puissance_kva = 9, modifie_le = now() WHERE email = '{email}'")
    sql(f"DELETE FROM clients WHERE email = '{email}'")
    print(f"INSERT, UPDATE et DELETE faits sur le client de test {email}", flush=True)

    t = time.time()
    while time.time() - t < 180:
        ops = [m.get("op") for m in messages_du_test(email)]
        if {"c", "u", "d"} <= set(ops):
            break
        time.sleep(3)
    else:
        sys.exit(f"echec : messages recus dans Kafka pour le client de test : {ops}")
    print(f"RESULTAT Kafka : {len(ops)} messages pour le client de test (operations {', '.join(ops)})", flush=True)

    compose("run", "--rm", "-T", "spark", "/work/spark/bronze_cdc.py", delai=1500)
    sortie = compose("run", "--rm", "-T", "spark", "/work/spark/verifier_cdc.py", email, delai=900,
                     verifier=False)
    print("\n".join(l for l in sortie.splitlines() if l.startswith(("RESULTAT", "|", "+"))), flush=True)
    if "manquant" in sortie or "RESULTAT client de test" not in sortie:
        sys.exit("echec : Bronze ne contient pas les trois operations")
    print(f"TEST CDC REUSSI en {time.time() - debut:.0f} s", flush=True)


if __name__ == "__main__":
    main()
