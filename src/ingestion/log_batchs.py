"""
Inventaire des batchs Bronze : (re)construit la table de suivi à partir des
fichiers déjà présents et l'exporte en JSON et en Parquet

Pourquoi un script séparé de bronze.py : l'ingestion reste légère (stdlib + requests),
et l'export analytique (Parquet, lisible par Spark/pandas) est un outil à part

Cycle de vie d'un batch:
    REÇU (fichier présent) -> VÉRIFIÉ (non tronqué, lisible) -> CHARGÉ (mesures écrites)
    ÉCHEC si une étape casse

Produit :
    data/bronze/_meta/batchs.json      (inventaire détaillé)
    data/bronze/_meta/batchs.parquet   (même inventaire, pour Spark/pandas)

Usage :
    python src/ingestion/log_batchs.py
"""
import hashlib
import json
from pathlib import Path

import pandas as pd

RACINE = Path(__file__).resolve().parents[2]
BRONZE_DIR = RACINE / "data" / "bronze" / "v2_journaliere"
META_DIR = RACINE / "data" / "bronze" / "_meta"


def checksum_mesures(mesures: list) -> str:
    donnees = json.dumps(mesures, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(donnees).hexdigest()


def inventorier() -> pd.DataFrame:
    """Parcourt les fichiers Bronze et construit une ligne d'inventaire par batch"""
    lignes = []
    for dossier in sorted(BRONZE_DIR.glob("station=*/annee=*")):
        station = dossier.parent.name.split("=", 1)[1]
        annee = int(dossier.name.split("=", 1)[1])
        fichiers = sorted(dossier.glob("ingestion_*.json"))

        recu = len(fichiers) > 0
        verifie = charge = False
        checksum = None
        nb_lignes = 0
        ingere_le = None
        fichier_retenu = None

        if recu:
            dernier = fichiers[-1]  #le plus récent (horodatage dans le nom)
            fichier_retenu = dernier.name
            try:
                contenu = json.loads(dernier.read_text(encoding="utf-8"))
                reponse = contenu["reponse_api"]
                mesures = reponse["mesures"]
                verifie = not reponse.get("tronque", False)  #non tronqué
                if verifie and isinstance(mesures, list):
                    charge = True
                    nb_lignes = reponse.get("n", len(mesures))
                    checksum = contenu["meta_ingestion"].get("checksum_sha256") or checksum_mesures(mesures)
                    ingere_le = contenu["meta_ingestion"].get("ingere_le")
            except (ValueError, KeyError, TypeError):
                pass  #fichier illisible -> reste en échec

        statut = "CHARGÉ" if charge else ("ÉCHEC" if recu else "ABSENT")
        lignes.append({
            "batch_id": f"{station}-{annee}",
            "station": station,
            "annee": annee,
            "source": "https://climato.chom.engineering/v2/journaliere",
            "nb_fichiers": len(fichiers),
            "nb_lignes": nb_lignes,
            "checksum": checksum,
            "recu": recu,
            "verifie": verifie,
            "charge": charge,
            "statut": statut,
            "fichier_retenu": fichier_retenu,
            "ingere_le": ingere_le,
        })
    return pd.DataFrame(lignes)


def main() -> None:
    if not BRONZE_DIR.exists():
        raise SystemExit(f"Bronze introuvable : {BRONZE_DIR} (lance d'abord l'ingestion)")

    inv = inventorier().sort_values(["station", "annee"]).reset_index(drop=True)
    META_DIR.mkdir(parents=True, exist_ok=True)

    inv.set_index("batch_id").to_json(META_DIR / "batchs.json", orient="index", indent=2, force_ascii=False)
    inv.to_parquet(META_DIR / "batchs.parquet", index=False)

    print(f"Batchs inventoriés : {len(inv)}")
    print(inv["statut"].value_counts().to_string())
    print(f"Total lignes (mesures) chargées : {int(inv['nb_lignes'].sum())}")
    print(f"Inventaire écrit : {(META_DIR / 'batchs.json').relative_to(RACINE)}")
    print(f"                   {(META_DIR / 'batchs.parquet').relative_to(RACINE)}")


if __name__ == "__main__":
    main()