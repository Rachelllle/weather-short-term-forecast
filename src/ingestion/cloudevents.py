"""
Annonce d'arrivée d'un batch au format CloudEvents
Découplage producteur / consommateur

Ce module écrit, pour chaque batch ingéré, un petit événement JSON conforme à la
spec CloudEvents 1.0 dans data/bronze/_events/. Silver pourrait lire ces
événements pour ne traiter que les nouveaux batchs (ingestion événementielle)

Ici on se contente de PRODUIRE les événements à partir de l'inventaire des batchs
(data/bronze/_meta/batchs.parquet) pour la démo

Usage :
    python src/ingestion/cloudevents_bonus.py
"""
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

RACINE = Path(__file__).resolve().parents[2]
INVENTAIRE = RACINE / "data" / "bronze" / "_meta" / "batchs.parquet"
EVENTS_DIR = RACINE / "data" / "bronze" / "_events"


def evenement_cloudevent(batch: dict) -> dict:
    """Construit un événement CloudEvents 1.0 pour un batch chargé"""
    return {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": "/bronze/v2_journaliere",          #qui produit l'événement
        "type": "engineering.chom.bronze.batch.charge",  #ce qui s'est passé
        "subject": batch["batch_id"],                 #de quel batch il s'agit
        "time": datetime.now(timezone.utc).isoformat(),
        "datacontenttype": "application/json",
        "data": {                                     #charge utile métier
            "batch_id": batch["batch_id"],
            "station": batch["station"],
            "annee": int(batch["annee"]),
            "nb_lignes": int(batch["nb_lignes"]),
            "checksum": batch["checksum"],
            "statut": batch["statut"],
        },
    }


def main() -> None:
    if not INVENTAIRE.exists():
        raise SystemExit("Inventaire absent : lance d'abord src/ingestion/log_batchs.py")

    inv = pd.read_parquet(INVENTAIRE)
    charges = inv[inv["statut"] == "CHARGÉ"]
    EVENTS_DIR.mkdir(parents=True, exist_ok=True)

    for _, batch in charges.iterrows():
        event = evenement_cloudevent(batch)
        fichier = EVENTS_DIR / f"{batch['batch_id']}.json"
        fichier.write_text(json.dumps(event, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"{len(charges)} evenements CloudEvents ecrits dans {EVENTS_DIR.relative_to(RACINE)}")
    #ex
    if len(charges):
        exemple = evenement_cloudevent(charges.iloc[0])
        print("\nExemple d'evenement :")
        print(json.dumps(exemple, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
