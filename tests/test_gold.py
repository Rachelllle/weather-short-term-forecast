"""Tests du Gold : incrémental identique au calcul complet, et reprise après un arrêt en cours de calcul.

Usage : python -m pytest tests/test_gold.py -v
"""
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "gold"))
import gold as g  # noqa: E402

COLONNES_SILVER = "station STRING, date DATE, tn DOUBLE, tx DOUBLE, tm DOUBLE, rr DOUBLE, jour_complet BOOLEAN"


@pytest.fixture(scope="module")
def spark():
    session = g.creer_session()
    yield session
    session.stop()


def mesures(station, debut, fin, decalage):
    """Une ligne par jour, de debut à fin inclus, avec une température saisonnière."""
    lignes, jour = [], debut
    while jour <= fin:
        tm = 10 + 10 * math.sin(2 * math.pi * (jour.timetuple().tm_yday - 110) / 365) + decalage
        lignes.append((station, jour, tm - 4, tm + 4, tm, 1.0, True))
        jour += timedelta(days=1)
    return lignes


def ecrire_silver(spark, dossier, lignes):
    """Ajoute des lignes au Silver de test, partitionné par année et mois comme le vrai."""
    from pyspark.sql import functions as F
    (
        spark.createDataFrame(lignes, COLONNES_SILVER)
        .withColumn("annee", F.year("date")).withColumn("mois", F.month("date"))
        .write.mode("append").partitionBy("annee", "mois").parquet(dossier.as_posix())
    )


@pytest.fixture
def projet(tmp_path):
    """Deux stations voisines (environ 11 km) ; Silver de 2023 à janvier 2026."""
    stations = tmp_path / "stations.csv"
    stations.write_text(
        "station,mfid,nom,latitude,longitude,altitude\nA,1,A,45.0,5.0,200\nB,2,B,45.1,5.0,300\n",
        encoding="utf-8",
    )
    return {"silver": tmp_path / "silver", "stations": stations, "tmp": tmp_path}


def lancer(spark, projet, nom, complet=False):
    return g.executer(
        spark, projet["silver"], projet["tmp"] / nom / "gold", projet["tmp"] / nom / "etat.json",
        projet["stations"], complet=complet,
    )


def contenu(spark, dossier):
    """Lignes du Gold triées, sans genere_le (qui date chaque génération)."""
    df = spark.read.parquet(dossier.as_posix()).drop("genere_le")
    colonnes = sorted(df.columns)
    return sorted(tuple(r) for r in df.select(*colonnes).collect())


def construire_historique(spark, projet):
    for station, decalage in (("A", 0.0), ("B", 1.0)):
        ecrire_silver(spark, projet["silver"], mesures(station, date(2023, 1, 1), date(2026, 1, 31), decalage))


def ajouter_fevrier_mars(spark, projet):
    for station, decalage in (("A", 0.0), ("B", 1.0)):
        ecrire_silver(spark, projet["silver"], mesures(station, date(2026, 2, 1), date(2026, 3, 31), decalage))


def test_incremental_identique_au_complet(spark, projet):
    construire_historique(spark, projet)
    assert lancer(spark, projet, "incr")["statut"] == "complet"  # premier lancement
    assert lancer(spark, projet, "incr")["statut"] == "a_jour"   # rien n'a changé

    ajouter_fevrier_mars(spark, projet)
    resultat = lancer(spark, projet, "incr")
    assert resultat["statut"] == "incremental"
    assert resultat["mois"] == [(2026, 1), (2026, 2), (2026, 3), (2026, 4)]

    lancer(spark, projet, "complet", complet=True)
    attendu = contenu(spark, projet["tmp"] / "complet" / "gold")
    assert contenu(spark, projet["tmp"] / "incr" / "gold") == attendu
    assert len(attendu) > 0


def test_mois_d_entrainement_modifie_recalcul_complet(spark, projet):
    construire_historique(spark, projet)
    lancer(spark, projet, "incr")
    ecrire_silver(spark, projet["silver"], [("A", date(2023, 6, 15), 1.0, 2.0, 1.5, 0.0, True)])
    assert lancer(spark, projet, "incr")["raison"] == "la normale saisonnière change"


def test_reprise_apres_arret(spark, projet, monkeypatch):
    construire_historique(spark, projet)
    lancer(spark, projet, "reprise")
    ajouter_fevrier_mars(spark, projet)

    # Arrêt simulé : les partitions sont écrites, mais pas l'état
    def panne(*_):
        raise RuntimeError("arrêt simulé")
    with monkeypatch.context() as m:
        m.setattr(g, "enregistrer_etat", panne)
        with pytest.raises(RuntimeError):
            lancer(spark, projet, "reprise")

    # La relance refait les mêmes mois et donne le même résultat qu'un calcul sans incident
    resultat = lancer(spark, projet, "reprise")
    assert resultat["statut"] == "incremental"
    assert resultat["mois"] == [(2026, 1), (2026, 2), (2026, 3), (2026, 4)]
    lancer(spark, projet, "complet", complet=True)
    assert contenu(spark, projet["tmp"] / "reprise" / "gold") == contenu(spark, projet["tmp"] / "complet" / "gold")