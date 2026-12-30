"""
Tests de résilience de la couche Bronze (recovery).

On prouve, sans appeler la vraie API (on la simule), les garanties du cours
« une interruption ne provoque ni perte ni double comptage » :

  1. Idempotence : relancer l'ingestion ne crée aucun doublon ni appel inutile.
  2. Idempotence par checksum : contenu identique -> aucun nouveau fichier.
  3. Coupure pendant l'écriture : rien n'est publié, la relance reprend proprement.
  4. Fichier corrompu : une année dont le JSON est illisible est retéléchargée.

Usage :
    python tests/test_recovery.py        # exécution directe (affiche OK / ÉCHEC)
    pytest tests/test_recovery.py        # ou via pytest
"""
import importlib.util
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests

RACINE = Path(__file__).resolve().parents[1]


class FausseReponse:
    def __init__(self, code, charge):
        self.status_code, self._charge = code, charge

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code), response=self)

    def json(self):
        return self._charge


def charger_bronze(tmp: Path, contenu_courant=None):
    """Charge bronze.py isolé dans un dossier temporaire, avec une API simulée."""
    spec = importlib.util.spec_from_file_location("bronze", RACINE / "src" / "ingestion" / "bronze.py")
    b = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(b)
    b.RACINE = tmp
    b.DATA_DIR = tmp / "data"  # pour que les chemins relatifs affichés restent valides
    b.BRONZE_DIR = tmp / "data" / "bronze" / "v2_journaliere"
    b.LOG_BATCHS = tmp / "data" / "bronze" / "_meta" / "batchs.json"
    b.PAUSE_ENTRE_APPELS = 0
    b.time.sleep = lambda s: None
    b.maintenant_utc = lambda: datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc)

    def faux_get(url, params, headers, timeout):
        annee = int(params["from"][:4])
        mesures = contenu_courant if contenu_courant is not None else [
            {"ic_id": params["station"], "date": f"{annee}-01-{i % 28 + 1:02d}", "tx": 10 + i % 7}
            for i in range(365)
        ]
        return FausseReponse(200, {"n": len(mesures), "tronque": False, "temps_ms": 1, "mesures": mesures})

    b.requests.get = faux_get
    return b


def _fichiers(bronze, station, annee):
    d = bronze.BRONZE_DIR / f"station={station}" / f"annee={annee}"
    return sorted(d.glob("ingestion_*.json"))


def test_idempotence_pas_de_doublon(tmp_path=None):
    """Relancer l'ingestion sur des années figées : aucun nouvel appel, aucun doublon."""
    tmp = tmp_path or Path("/tmp/rec1")
    b = charger_bronze(tmp)
    sys.argv = ["bronze.py", "--stations", "AAA", "--debut", "2022", "--fin", "2023"]
    assert b.main() == 0
    avant = len(_fichiers(b, "AAA", 2022)) + len(_fichiers(b, "AAA", 2023))

    b2 = charger_bronze(tmp)  # 2e exécution
    assert b2.main() == 0
    apres = len(_fichiers(b2, "AAA", 2022)) + len(_fichiers(b2, "AAA", 2023))
    assert avant == apres == 2, f"doublon detecte : {avant} -> {apres}"


def test_checksum_annee_en_cours(tmp_path=None):
    """Année en cours, contenu identique : aucun nouveau fichier (idempotence par checksum)."""
    tmp = tmp_path or Path("/tmp/rec2")
    fixe = [{"ic_id": "BBB", "date": "2026-01-01", "tx": 5}]
    b = charger_bronze(tmp, contenu_courant=fixe)
    sys.argv = ["bronze.py", "--stations", "BBB", "--debut", "2026", "--fin", "2026"]
    b.main()
    b2 = charger_bronze(tmp, contenu_courant=fixe)
    b2.main()
    assert len(_fichiers(b2, "BBB", 2026)) == 1, "un 2e fichier a ete cree malgre un contenu identique"


def test_coupure_pendant_ecriture(tmp_path=None):
    """Arrêt brutal entre l'écriture du .tmp et le renommage : aucun batch publié,
    et la relance produit exactement un fichier valide."""
    tmp = tmp_path or Path("/tmp/rec3")
    sys.argv = ["bronze.py", "--stations", "CCC", "--debut", "2023", "--fin", "2023"]

    b = charger_bronze(tmp)

    def ecriture_coupee(fichier, contenu):
        fichier.with_suffix(".tmp").write_text('{"incomplet', encoding="utf-8")
        raise KeyboardInterrupt  # le processus s'arrête ici, comme un kill

    b.ecrire_atomique = ecriture_coupee
    try:
        b.main()
        raise AssertionError("la coupure simulée n'a pas eu lieu")
    except KeyboardInterrupt:
        pass
    assert _fichiers(b, "CCC", 2023) == [], "un fichier incomplet a été publié"

    b2 = charger_bronze(tmp)  # relance
    assert b2.main() == 0
    fichiers = _fichiers(b2, "CCC", 2023)
    assert len(fichiers) == 1
    assert len(json.loads(fichiers[0].read_text(encoding="utf-8"))["reponse_api"]["mesures"]) == 365


def test_fichier_corrompu_retelecharge(tmp_path=None):
    """Une année figée dont le JSON est corrompu est détectée ET réparée par la relance."""
    tmp = tmp_path or Path("/tmp/rec4")
    sys.argv = ["bronze.py", "--stations", "DDD", "--debut", "2023", "--fin", "2023"]
    b = charger_bronze(tmp)
    b.main()
    d = b.BRONZE_DIR / "station=DDD" / "annee=2023"
    _fichiers(b, "DDD", 2023)[-1].write_text("{ json casse")  # on corrompt le fichier
    assert b.deja_complet(d, 2023) is False

    b2 = charger_bronze(tmp)  # relance
    assert b2.main() == 0
    assert b2.deja_complet(d, 2023) is True, "le fichier corrompu n'a pas été réparé"


def main():
    import tempfile
    tests = [test_idempotence_pas_de_doublon, test_checksum_annee_en_cours,
             test_coupure_pendant_ecriture, test_fichier_corrompu_retelecharge]
    for t in tests:
        with tempfile.TemporaryDirectory() as d:
            t(Path(d))
        print(f"OK  {t.__name__}")
    print("\nTous les tests de recovery passent.")


if __name__ == "__main__":
    main()