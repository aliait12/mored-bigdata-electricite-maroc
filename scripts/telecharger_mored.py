"""Telecharge les fichiers WP de MORED et controle leur empreinte SHA-256.

    py scripts\\telecharger_mored.py             telecharge les fichiers absents (environ 320 Mo au total)
    py scripts\\telecharger_mored.py --verifier  controle les fichiers presents, sans rien telecharger

Source : https://github.com/MOREDataset/MORED  (bibliotheque standard uniquement)
"""
import argparse
import hashlib
import sys
import urllib.request
from pathlib import Path

DOSSIER = Path(__file__).resolve().parents[1] / "data" / "mored" / "wp"

# nom : (identifiant Google Drive, SHA-256 du fichier controle le 2026-11-26)
FICHIERS = {
    "APT1.csv": ("1V9t0CF1re0DFHXqDDa9hba87DNaB3Nvm", "24a9de88181bdd1bab90de218e5bc30ebebae29c19002165e25761793b45e56b"),
    "APT2.csv": ("1Th8jFVNpv2K-81KezYgHJSmvq93jNl7i", "1c3ddf36d00b262092f9d51ea6ee6bfc9c0aadc2af3ac38b57dd8912c9bc6d24"),
    "APT3.csv": ("1H8_IHfaVBkwfahQpqUzlHbbPLfDBMmhN", "9e92a287f4b95fa900d4a92753a9959b5c886dcc7de0c9431f0906bcd4ffaf9a"),
    "APT4.csv": ("1niSxTd3dfrNKo9w4-S41XtU1_bF-br73", "5c297665f20c5d77adbfc7ed3d7439c320ceabcb70117d05a83e9dfe911abaa0"),
    "APT5.csv": ("1J1Eu2VfMRNQKxOlRmF3FY6Z_ZjHcW5TW", "66a0d47807ff661ac37a1748fd1edfee2b1174c476ee48e99113842bdc62ffb2"),
    "APT6.csv": ("1ept4Kbbei_czsGdMwCbg59bS2biBlhlx", "adfc2816a6bdf4c184555acdf012e635a76511d9733b78dccfe6cdf2cba63019"),
    "APT7.csv": ("17QD-xWMORwvNKV6gZhhFSOymRbuPCx5R", "d634506e6c71242a5952abf4050d06bc9cf166ed353a732857f4938ed172b5e9"),
    "APT8.csv": ("1OC9vEv-bknnaEzVSKxMKhagrsUBfNVAh", "62f6a5d53524e4c05f608fd96ba9eb4c56cc2269c2f6cfe96c96e303c32dc863"),
    "APT9.csv": ("13PsJ0eR-CJHnPUkQAdVzD6jerjuLaGrW", "0b2219961bbc02c99d0d4952b3861f782c2d4dbf3acf3c4e2556645ad3dfce11"),
    "APT10.csv": ("14kHxrpSHk8_m8k1eRTfmNBi9pzPEmS6r", "8c7e7de449915d52a05844cb1557f0f85d420df853470f8ee7f7b76a0a1213a6"),
    "APT11.csv": ("1U-MKHjauD9IJUVv_a0-WZQFkVJ9AfSTV", "8caaa69d16501b10f6ae96a14225d3f1306c5c8698b422997cd8d4094dd7a7ef"),
    "APT12.csv": ("1YTTLcsexpEEOlo7QShtRXe2qUbBPGBFB", "4f8641688ea1cb28cc9c829ce845d01f2db655ae76e510d6513579b0cb57be88"),
}


def empreinte(chemin):
    h = hashlib.sha256()
    with chemin.open("rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--verifier", action="store_true")
    args = parser.parse_args()
    DOSSIER.mkdir(parents=True, exist_ok=True)
    erreurs = 0
    for nom, (identifiant, attendu) in FICHIERS.items():
        chemin = DOSSIER / nom
        if not chemin.exists() and not args.verifier:
            print("telechargement", nom, flush=True)
            temporaire = chemin.with_suffix(".part")
            url = f"https://drive.google.com/uc?export=download&id={identifiant}"
            with urllib.request.urlopen(url, timeout=120) as reponse, temporaire.open("wb") as f:
                while bloc := reponse.read(1 << 20):
                    f.write(bloc)
            temporaire.replace(chemin)
        if not chemin.exists():
            etat = "ABSENT"
        else:
            etat = "OK" if empreinte(chemin) == attendu else "EMPREINTE DIFFERENTE"
        erreurs += etat != "OK"
        print(f"{nom:10s} {etat}")
    sys.exit(1 if erreurs else 0)


if __name__ == "__main__":
    main()
