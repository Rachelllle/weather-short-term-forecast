"""Tests des stations voisines : la version optimisée donne exactement le même résultat que la naïve.

Usage : python -m pytest tests/test_voisines.py -v
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "gold"))
import voisines as v  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    
    session = v.creer_session("2")
    yield session
    session.stop()


def trier(df):
    return sorted(tuple(r) for r in df.collect())


def test_naive_et_optimisee_identiques_sur_la_france(spark):
    stations = v.lire_stations_france(spark).cache()
    naive, optimisee = trier(v.voisines_naive(stations)), trier(v.voisines_optimisee(stations))
    assert naive == optimisee
    assert len(naive) > 0


def test_k_plus_proches_dans_le_rayon_et_egalite_departagee(spark):
    # A au centre ; B et C à la même distance de A ; D plus loin ; E hors du rayon de 50 km
    stations = spark.createDataFrame(
        [("A", 45.0, 5.0), ("C", 45.1, 5.0), ("B", 44.9, 5.0), ("D", 45.0, 5.3), ("E", 46.0, 5.0)],
        "station STRING, latitude DOUBLE, longitude DOUBLE",
    )
    for calcul in (v.voisines_naive, v.voisines_optimisee):
        voisines_a = [(r[1], r[2]) for r in trier(calcul(stations, k=2)) if r[0] == "A"]
        assert voisines_a == [("B", 1), ("C", 2)]  # égalité de distance : B passe avant C
        assert "E" not in {r[0] for r in trier(calcul(stations, k=2))}  # aucune voisine à moins de 50 km