"""Tests du Silver : contrôles qualité, réconciliation, incrémental et reprise après panne.

Usage : python -m pytest tests -v
"""
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "transformation"))
import silver as s  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = s.creer_session()
    yield session
    session.stop()


def mesure(jour, **valeurs):
    base = {"ic_id": "A", "mfid": "1", "date": jour.isoformat() if isinstance(jour, date) else jour,
            "tn": 5.0, "tx": 15.0, "tm": 10.0, "tntxm": 10.0, "rr": 0.0, "n_obs": 48,
            "n_obs_rejetees": 0, "statut_extremes": "quotidien"}
    return {**base, **valeurs}


def ecrire_bronze(bronze, annee, ingere_le, mesures, n=None):
    dossier = bronze / "station=A" / f"annee={annee}"
    dossier.mkdir(parents=True, exist_ok=True)
    contenu = {
        "meta_ingestion": {"ingere_le": ingere_le, "parametres": {"station": "A", "from": f"{annee}-01-01"}},
        "reponse_api": {"n": len(mesures) if n is None else n, "mesures": mesures},
    }
    (dossier / f"ingestion_{ingere_le}.json").write_text(json.dumps(contenu), encoding="utf-8")


def debut_annee(annee, **valeurs):
    """Janvier à avril : assez de mois pour tester les partitions, sans alourdir Spark."""
    jours = (date(annee, 5, 1) - date(annee, 1, 1)).days
    return [mesure(date(annee, 1, 1) + timedelta(days=i), **valeurs) for i in range(jours)]


def lire(spark, chemin):
    return spark.read.parquet(chemin.as_posix())


def fichiers_parquet(dossier):
    return {p.relative_to(dossier).as_posix(): p.stat().st_mtime_ns for p in dossier.rglob("*.parquet")}


def contenu(spark, silver):
    lignes = lire(spark, silver / "journaliere").drop("fichier_source").collect()
    return [tuple(r) for r in sorted(lignes, key=lambda r: (r["station"], r["date"]))]


def construire_bronze_historique(bronze):
    ecrire_bronze(bronze, 2018, "20260101T000000Z", debut_annee(2018))
    ecrire_bronze(bronze, 2019, "20260101T000001Z", debut_annee(2019))


def test_controles_qualite_et_reconciliation(spark, tmp_path):
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    mesures = [
        mesure("2020-01-01"),
        mesure("2020-01-02", tn=20.0, tx=10.0),  # Q2
        mesure("2020-01-03", tn=-60.0, tm=-60.0),  # Q3
        mesure("2020-01-04", rr=-1.0),  # Q4
        mesure("2020-01-05", tm=30.0),  # Q5
        mesure("2020-01-06", n_obs=10),  # Q6
        mesure("pas-une-date"),  # Q1
        mesure("2020-01-08"),
    ]
    ecrire_bronze(bronze, 2020, "20260101T000000Z", mesures)
    # Correction plus récente du 8 janvier : l'ancienne ligne devient un doublon
    ecrire_bronze(bronze, 2020, "20260102T000000Z", [mesure("2020-01-08", tm=11.0)])
    dossier_2021 = bronze / "station=A" / "annee=2021"
    dossier_2021.mkdir(parents=True)
    (dossier_2021 / "ingestion_20260103T000000Z.json").write_text(
        json.dumps({"meta_ingestion": {"ingere_le": "20260103T000000Z"}}), encoding="utf-8"
    )  # JSON valide mais sans mesures
    (dossier_2021 / "ingestion_20260104T000000Z.json").write_text("{pas du json", encoding="utf-8")

    s.executer(spark, bronze, silver)

    colonnes = set(lire(spark, silver / "journaliere").columns)
    assert {"station", "date", "tn", "tx", "tm", "rr", "jour_complet"} <= colonnes  # lues par le Gold
    assert not {"ic_id", "tntxm", "statut_extremes"} & colonnes

    table = {r["date"]: r for r in lire(spark, silver / "journaliere").collect()}
    assert table[date(2020, 1, 1)]["qc_flag"] == "OK" and table[date(2020, 1, 1)]["jour_complet"]
    assert table[date(2020, 1, 4)]["qc_flag"] == "SUSPECT" and table[date(2020, 1, 4)]["rr"] is None
    assert table[date(2020, 1, 4)]["pluie_invalide"]
    assert table[date(2020, 1, 5)]["qc_motifs"] == ["Q5"]
    assert table[date(2020, 1, 6)]["qc_motifs"] == ["Q6"] and not table[date(2020, 1, 6)]["jour_complet"]
    assert table[date(2020, 1, 8)]["tm"] == 11.0
    # Les jours INVALIDES sont retirés du Silver et remplacés par une ligne sans valeur
    for jour in (2, 3):
        ligne = table[date(2020, 1, jour)]
        assert ligne["jour_present"] and ligne["temperatures_invalides"] and ligne["tm"] is None
        assert not ligne["jour_complet"]

    quarantaine = {r["date_brute"]: r["qc_motifs"] for r in lire(spark, silver / "quarantaine").collect()}
    assert quarantaine == {"2020-01-02": ["Q2", "Q5"], "2020-01-03": ["Q3"], "pas-une-date": ["Q1"]}

    # Même identifiant de batch que le journal du Bronze : station-année
    bilan = {r["batch_id"]: r for r in s.reconciliation_par_batch(lire(spark, silver / "bilan_batch")).collect()}
    batch = bilan["A-2020"]  # fichier d'origine (8 lignes) + correction (1 ligne)
    assert (batch["bronze"], batch["silver"], batch["doublons"], batch["quarantaine"]) == (9, 5, 1, 3)
    assert batch["statut"] == "OK"
    assert bilan["A-2021"]["statut"] == "ILLISIBLE" and bilan["A-2021"]["fichiers_illisibles"] == 2


def test_ecart_si_le_fichier_declare_plus_de_lignes_que_recu(spark, tmp_path):
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    ecrire_bronze(bronze, 2020, "20260101T000000Z", [mesure("2020-01-01")], n=3)
    s.executer(spark, bronze, silver)
    bilan = s.reconciliation_par_batch(lire(spark, silver / "bilan_batch")).collect()
    assert bilan[0]["statut"] == "ECART" and bilan[0]["ecart"] == 2


def test_correction_historique_ne_recalcule_que_les_partitions_touchees(spark, tmp_path):
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    construire_bronze_historique(bronze)
    s.executer(spark, bronze, silver)
    avant = fichiers_parquet(silver / "journaliere")

    # Correction de mars 2018 reçue plus tard
    ecrire_bronze(bronze, 2018, "20260201T000000Z", [mesure("2018-03-10", tm=12.5)])
    resultat = s.executer(spark, bronze, silver)

    assert resultat["mois"] == [(2018, 3)]
    apres = fichiers_parquet(silver / "journaliere")
    modifies = {f for f in apres if avant.get(f) != apres[f]}
    assert modifies and all(f.startswith("annee=2018/mois=3/") for f in modifies)
    assert {f for f in avant if f.startswith("annee=2019")} <= set(apres)

    ligne = lire(spark, silver / "journaliere").filter("date = '2018-03-10'").collect()
    assert len(ligne) == 1 and ligne[0]["tm"] == 12.5

    # Le résultat incrémental est identique à une reconstruction totale
    s.executer(spark, bronze, tmp_path / "silver_complet", complet=True)
    assert contenu(spark, silver) == contenu(spark, tmp_path / "silver_complet")


def test_meme_fichier_reingere_ne_cree_pas_de_doublon(spark, tmp_path):
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    construire_bronze_historique(bronze)
    s.executer(spark, bronze, silver)
    lignes = lire(spark, silver / "journaliere").count()

    assert s.executer(spark, bronze, silver)["statut"] == "a_jour"
    assert lire(spark, silver / "journaliere").count() == lignes

    # Même contenu sous un autre nom : le fichier est relu, mais les lignes sont dédoublonnées
    ecrire_bronze(bronze, 2018, "20260301T000000Z", debut_annee(2018))
    s.executer(spark, bronze, silver)
    table = lire(spark, silver / "journaliere")
    assert table.count() == lignes and table.select("station", "date").distinct().count() == lignes


def test_panne_pendant_l_ecriture_puis_reprise(spark, tmp_path, monkeypatch):
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    construire_bronze_historique(bronze)
    s.executer(spark, bronze, silver)

    ecrire_bronze(bronze, 2018, "20260201T000000Z", [mesure("2018-03-10", tm=12.5)])
    ecrire_bronze(bronze, 2020, "20260202T000000Z", debut_annee(2020))

    def panne(*_):
        raise RuntimeError("coupure")

    with monkeypatch.context() as m:
        m.setattr(s, "enregistrer_etat", panne)
        with pytest.raises(RuntimeError):
            s.executer(spark, bronze, silver)  # données écrites, état non enregistré

    assert s.executer(spark, bronze, silver)["statut"] == "incremental"
    assert s.executer(spark, bronze, silver)["statut"] == "a_jour"
    reprise = contenu(spark, silver)
    s.executer(spark, bronze, tmp_path / "silver_complet", complet=True)
    assert reprise == contenu(spark, tmp_path / "silver_complet")
    assert len(reprise) == len({(r[0], r[2]) for r in reprise})  # aucun doublon (station, jour)


def test_calendrier_comble_les_mois_entre_deux_arrivees(spark, tmp_path):
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    ecrire_bronze(bronze, 2018, "20260101T000000Z", [mesure("2018-01-01")])
    s.executer(spark, bronze, silver)
    ecrire_bronze(bronze, 2018, "20260102T000000Z", [mesure("2018-06-15")])
    s.executer(spark, bronze, silver)

    table = lire(spark, silver / "journaliere")
    assert table.count() == (date(2018, 6, 15) - date(2018, 1, 1)).days + 1
    assert not table.filter("date = '2018-04-01'").first()["jour_present"]
