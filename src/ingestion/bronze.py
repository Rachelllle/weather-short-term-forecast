"""
Ingestion Bronze : télécharge les données journalières depuis l'API climato
et les stocke telles quelles (JSON brut + métadonnées), sans aucune transformation.

Règles :
  - une requête par station et par année
  - les années consolidées déjà présentes ne sont pas retéléchargées
  - l'année en cours (et l'année précédente jusqu'au 15 janvier) est retéléchargée
    à chaque lancement, car ses données peuvent encore arriver ou être corrigées
  - idempotence par checksum : si le contenu téléchargé est identique au dernier
    enregistré, on n'écrit pas de nouveau fichier (slide « Une ingestion idempotente »)
  - écriture atomique : un fichier est soit complet, soit absent
  - une réponse tronquée n'est jamais enregistrée
  - réessais seulement pour les erreurs temporaires (réseau, 429, 5xx)
  - inventaire des batchs persisté dans data/bronze/_meta/batchs.json
    (batch_id, source, checksum, nb_lignes, statut, maj_le) : suivi du cycle de vie
  - une année en échec n'arrête pas les autres ; le script se termine en erreur
    (code 1) si au moins une année a échoué, pour que l'orchestrateur le sache

Usage :
    python src/ingestion/bronze.py                          # station 07486, de 2015 à l'année en cours
    python src/ingestion/bronze.py --stations 07486 --debut 2015 --fin 2026
"""
import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

API_URL = "https://climato.chom.engineering/v2/journaliere"


RACINE = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("DATA_DIR", RACINE / "data"))  # /data dans le conteneur
BRONZE_DIR = DATA_DIR / "bronze" / "v2_journaliere"
LOG_BATCHS = DATA_DIR / "bronze" / "_meta" / "batchs.json"  #inventaire des batchs

PAUSE_ENTRE_APPELS = 1.0
NB_ESSAIS = 3
DELAI_TIMEOUT = 30
JOUR_CONSOLIDATION = (1, 15)
# Stations ingérées par défaut : 07486 et ses voisines
# (Isère, Rhône, Savoie, Haute-Savoie). Même liste pour toute l'équipe.
STATIONS = [
    "07469", "07480", "07486", "07577",
    "MF38021001", "MF38034001", "MF38153001", "MF38162001", "MF38207001",
    "MF38285001", "MF38299001", "MF38342001", "MF38504001", "MF38527001",
    "MF69141001", "MF69204002", "MF69258001",
    "MF73040005", "MF73206001",
    "MF74173001", "MF74256001", "MF74258002",
]
EN_TETES = {"User-Agent": "ESGI-M2-IABD-projet-architecture-cloud (ingestion Bronze)"}


def maintenant_utc() -> datetime:
    return datetime.now(timezone.utc)


def annee_consolidee(annee: int, maintenant: datetime) -> bool:
    """Vrai si les données de l'année ne bougeront plus (on peut ne plus les retélécharger)"""
    if annee < maintenant.year - 1:
        return True
    if annee == maintenant.year - 1:
        return (maintenant.month, maintenant.day) >= JOUR_CONSOLIDATION
    return False


def deja_complet(dossier: Path, annee: int) -> bool:
    fichiers = sorted(dossier.glob("ingestion_*.json"))  #y a t il au moins un fichier json ?
    if not fichiers:
        return False
    dernier = fichiers[-1]

    mois, jour = JOUR_CONSOLIDATION
    seuil = f"{annee + 1}{mois:02d}{jour:02d}T000000Z"
    horodatage = dernier.stem.removeprefix("ingestion_")
    if horodatage < seuil:
        return False

    try:
        contenu = json.loads(dernier.read_text(encoding="utf-8"))
        return isinstance(contenu["reponse_api"]["mesures"], list)
    except (ValueError, KeyError, TypeError):
        return False


def calculer_checksum(mesures: list) -> str:
    """SHA-256 des seules mesures : stable même si l'enveloppe (temps_ms...) change"""
    donnees = json.dumps(mesures, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(donnees).hexdigest()


def checksum_dernier_fichier(dossier: Path):
    """Empreinte du dernier fichier enregistré, ou None s'il est absent ou illisible.

    On lit le fichier lui-même, pas l'inventaire : un fichier corrompu, ou un arrêt
    survenu avant l'écriture de l'inventaire, ne peut donc pas fausser la comparaison.
    """
    fichiers = sorted(dossier.glob("ingestion_*.json"))
    if not fichiers:
        return None
    try:
        contenu = json.loads(fichiers[-1].read_text(encoding="utf-8"))
        return calculer_checksum(contenu["reponse_api"]["mesures"])
    except (ValueError, KeyError, TypeError):
        return None


def erreur_temporaire(erreur: requests.RequestException) -> bool:
    if isinstance(erreur, requests.HTTPError) and erreur.response is not None:
        code = erreur.response.status_code
        return code == 429 or code >= 500
    return True


def appeler_api(station: str, debut: str, fin: str) -> dict:
    params = {"station": station, "from": debut, "to": fin}
    for essai in range(1, NB_ESSAIS + 1):
        try:
            reponse = requests.get(API_URL, params=params, headers=EN_TETES, timeout=DELAI_TIMEOUT)
            reponse.raise_for_status()
            return reponse.json()
        except requests.RequestException as erreur:
            if not erreur_temporaire(erreur) or essai == NB_ESSAIS:
                raise
            attente = 2 ** essai
            print(f"  Erreur temporaire ({erreur}), nouvel essai dans {attente} s...")
            time.sleep(attente)


def ecrire_atomique(fichier: Path, contenu: dict) -> None:
    temporaire = fichier.with_suffix(".tmp")
    temporaire.write_text(json.dumps(contenu, ensure_ascii=False), encoding="utf-8")
    temporaire.replace(fichier)


def charger_log() -> dict:
    """Charge l'inventaire des batchs (dict indexé par batch_id)"""
    if LOG_BATCHS.exists():
        try:
            return json.loads(LOG_BATCHS.read_text(encoding="utf-8"))
        except ValueError:
            pass
    return {}


def ecrire_log(log: dict) -> None:
    """Écrit l'inventaire des batchs de façon atomique"""
    LOG_BATCHS.parent.mkdir(parents=True, exist_ok=True)
    temporaire = LOG_BATCHS.with_suffix(".tmp")
    temporaire.write_text(json.dumps(log, ensure_ascii=False, indent=2), encoding="utf-8")
    temporaire.replace(LOG_BATCHS)


def ingerer_annee(station: str, annee: int, log: dict) -> str:
    """Ingère une année pour une station et met à jour l'inventaire. Renvoie le statut"""
    batch_id = f"{station}-{annee}"
    dossier = BRONZE_DIR / f"station={station}" / f"annee={annee}"
    maintenant = maintenant_utc()
    horodatage = maintenant.strftime("%Y%m%dT%H%M%SZ")

    #Année figée et déjà complète : on ne rappelle même pas l'API
    if annee_consolidee(annee, maintenant) and deja_complet(dossier, annee):
        print(f"  {station} {annee} : déjà présent, ignoré")
        return "ignoree"

    debut, fin = f"{annee}-01-01", f"{annee + 1}-01-01"
    contenu = appeler_api(station, debut, fin)

    if contenu.get("tronque"):
        log[batch_id] = {**log.get(batch_id, {}), "batch_id": batch_id, "station": station,
                         "annee": annee, "source": API_URL, "statut": "ÉCHEC",
                         "erreur": "réponse tronquée", "maj_le": horodatage}
        raise RuntimeError("réponse tronquée : données incomplètes, rien n'est enregistré")

    mesures = contenu.get("mesures", [])
    checksum = calculer_checksum(mesures)

    # Idempotence par checksum : contenu identique au dernier fichier lisible -> rien à réécrire
    if checksum_dernier_fichier(dossier) == checksum:
        dernier = sorted(dossier.glob("ingestion_*.json"))[-1]
        log[batch_id] = {**log.get(batch_id, {}), "batch_id": batch_id, "station": station,
                         "annee": annee, "source": API_URL, "checksum": checksum,
                         "nb_lignes": contenu.get("n", len(mesures)), "fichier": dernier.name,
                         "statut": "CHARGÉ", "maj_le": horodatage}
        log[batch_id].pop("erreur", None)
        print(f"  {station} {annee} : contenu inchangé (même checksum), aucun nouveau fichier")
        return "inchangee"

    enregistrement = {
        "meta_ingestion": {
            "source": API_URL,
            "parametres": {"station": station, "from": debut, "to": fin},
            "ingere_le": horodatage,
            "checksum_sha256": checksum,
        },
        "reponse_api": contenu,
    }

    dossier.mkdir(parents=True, exist_ok=True)
    fichier = dossier / f"ingestion_{horodatage}.json"
    ecrire_atomique(fichier, enregistrement)
    print(f"  {station} {annee} : {contenu.get('n', 0)} jours -> {fichier.relative_to(DATA_DIR)}")

    log[batch_id] = {
        "batch_id": batch_id,
        "station": station,
        "annee": annee,
        "source": API_URL,
        "checksum": checksum,
        "nb_lignes": contenu.get("n", len(mesures)),
        "fichier": fichier.name,
        "statut": "CHARGÉ",
        "maj_le": horodatage,
    }

    time.sleep(PAUSE_ENTRE_APPELS)
    return "telechargee"


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingestion Bronze")
    parser.add_argument("--stations", nargs="+", default=STATIONS)
    parser.add_argument("--debut", type=int, default=2015)
    parser.add_argument("--fin", type=int, default=maintenant_utc().year)
    args = parser.parse_args()

    log = charger_log()
    bilan = {"telechargee": 0, "ignoree": 0, "inchangee": 0}
    echecs = []

    for station in args.stations:
        print(f"Station {station}")
        for annee in range(args.debut, args.fin + 1):
            try:
                bilan[ingerer_annee(station, annee, log)] += 1
            except Exception as erreur:
                print(f"  {station} {annee} : ÉCHEC ({erreur})")
                echecs.append(f"{station} {annee}")
        ecrire_log(log)  #on sauvegarde l'inventaire après chaque station

    ecrire_log(log)
    print(f"Bilan : {bilan['telechargee']} téléchargée(s), {bilan['inchangee']} inchangée(s), "
          f"{bilan['ignoree']} ignorée(s), {len(echecs)} échec(s)")
    print(f"Inventaire des batchs : {LOG_BATCHS.relative_to(DATA_DIR)}")
    if echecs:
        print("Années en échec : " + ", ".join(echecs))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())