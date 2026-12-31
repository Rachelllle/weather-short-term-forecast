"""Validation du Gold par rapport à la référence du portail Infoclimat.

Pour quelques stations et une période courte, on interroge de nouveau l'API du portail
(référence indépendante de nos fichiers Bronze) et on compare, jour par jour, les valeurs
tm, tn, tx et rr du Gold avec celles de l'API. L'écart attendu est nul : la chaîne
Bronze -> Silver -> Gold ne doit ni modifier ni inventer de valeur.

Seuls les jours présents dans le Gold sont comparés : les jours incomplets, en quarantaine
ou retirés par le découpage chronologique ne sont pas dans le Gold, c'est normal.

Usage :
    python src/validation/valider_portail.py
    python src/validation/valider_portail.py --stations 07486 07469 --debut 2024-01-01 --fin 2024-02-01

Le script se termine en erreur (code 1) si un écart n'est pas nul ou si aucun jour n'a pu être comparé.
"""
import argparse
import os
import sys
from pathlib import Path

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

API_URL = "https://climato.chom.engineering/v2/journaliere"
EN_TETES = {"User-Agent": "ESGI-M2-IABD-projet-architecture-cloud (validation Gold)"}
DELAI_TIMEOUT = 60

RACINE = Path(__file__).resolve().parents[2]
DOSSIER_GOLD = (RACINE / "data" / "gold" / "jeu_apprentissage").as_posix()

# Trois types de stations : 48 observations par jour, 24 par jour, réseau MF
STATIONS = ["07486", "07469", "MF38034001"]
DEBUT, FIN = "2024-01-01", "2024-02-01"  # fin exclue, comme dans l'API
VARIABLES = ["tm", "tn", "tx", "rr"]
TOLERANCE = 1e-9  # les valeurs ne sont jamais recalculées : on attend une égalité exacte


def reference_portail(station: str, debut: str, fin: str) -> dict:
    """Valeurs de l'API pour une station : {date 'AAAA-MM-JJ': {variable: valeur}}."""
    reponse = requests.get(
        API_URL, params={"station": station, "from": debut, "to": fin},
        headers=EN_TETES, timeout=DELAI_TIMEOUT,
    )
    reponse.raise_for_status()
    contenu = reponse.json()
    if contenu.get("tronque"):
        raise RuntimeError(f"réponse tronquée pour {station} : réduis la période")
    return {m["date"]: {v: m.get(v) for v in VARIABLES} for m in contenu.get("mesures", [])}


def lire_gold(spark: SparkSession, stations: list[str], debut: str, fin: str) -> dict:
    """Valeurs du Gold : {(station, date 'AAAA-MM-JJ'): {variable: valeur}}."""
    lignes = (
        spark.read.parquet(DOSSIER_GOLD)
        .filter(F.col("station").isin(stations) & (F.col("date") >= debut) & (F.col("date") < fin))
        .select("station", F.date_format("date", "yyyy-MM-dd").alias("date"), *VARIABLES)
        .collect()
    )
    return {(r["station"], r["date"]): {v: r[v] for v in VARIABLES} for r in lignes}


def comparer(station: str, gold: dict, portail: dict) -> dict:
    """Écart maximal par variable sur les jours du Gold, et jours introuvables dans l'API."""
    jours = sorted(d for (s, d) in gold if s == station)
    ecarts = {v: 0.0 for v in VARIABLES}
    absents_api, valeurs_differentes = [], []
    for jour in jours:
        if jour not in portail:
            absents_api.append(jour)
            continue
        for v in VARIABLES:
            a, b = gold[(station, jour)][v], portail[jour][v]
            if a is None or b is None:
                ecart = 0.0 if a is None and b is None else float("inf")
            else:
                ecart = abs(a - b)
            ecarts[v] = max(ecarts[v], ecart)
            if ecart > TOLERANCE:
                valeurs_differentes.append((jour, v, a, b))
    return {
        "jours_compares": len(jours) - len(absents_api),
        "jours_portail": len(portail),
        "ecarts": ecarts,
        "absents_api": absents_api,
        "differences": valeurs_differentes,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Validation du Gold par rapport au portail")
    parser.add_argument("--stations", nargs="+", default=STATIONS)
    parser.add_argument("--debut", default=DEBUT)
    parser.add_argument("--fin", default=FIN, help="date de fin exclue")
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = SparkSession.builder.appName("valider_portail").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    gold = lire_gold(spark, args.stations, args.debut, args.fin)
    spark.stop()

    print(f"Validation Gold / portail du {args.debut} au {args.fin} (fin exclue)\n")
    print(f"{'station':<12} {'jours comparés':>14} {'jours portail':>13}  " + "  ".join(f"{'écart ' + v:>9}" for v in VARIABLES))
    valide = True
    for station in args.stations:
        try:
            portail = reference_portail(station, args.debut, args.fin)
        except Exception as erreur:  # une station en échec n'arrête pas les autres
            print(f"{station:<12} ÉCHEC de l'appel au portail ({erreur})")
            valide = False
            continue
        r = comparer(station, gold, portail)
        print(f"{station:<12} {r['jours_compares']:>14} {r['jours_portail']:>13}  "
              + "  ".join(f"{r['ecarts'][v]:>9.3g}" for v in VARIABLES))
        if r["jours_compares"] == 0:
            print(f"  -> aucun jour comparé pour {station}")
            valide = False
        if r["absents_api"]:
            print(f"  -> {len(r['absents_api'])} jour(s) du Gold absents du portail : {', '.join(r['absents_api'][:5])}")
            valide = False
        for jour, v, a, b in r["differences"][:5]:
            print(f"  -> {jour} {v} : Gold = {a}, portail = {b}")
        if r["differences"]:
            valide = False

    print("\nRésultat :", "VALIDE, écart nul sur toutes les stations" if valide else "ÉCHEC, voir le détail ci-dessus")
    return 0 if valide else 1


if __name__ == "__main__":
    sys.exit(main())