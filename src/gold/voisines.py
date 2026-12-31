"""Stations voisines en PySpark : les k stations les plus proches à moins d'un rayon donné.

Une voisine d'une station est l'une de ses K stations les plus proches à moins de RAYON_KM,
distance à vol d'oiseau (formule de Haversine). En cas d'égalité de distance, on départage
par identifiant de station : le résultat est toujours le même.

Deux versions, qui doivent donner exactement le même résultat :
  - naive     : produit cartésien de toutes les paires de stations (n² distances calculées)
  - optimisee : la France est découpée en cases de la taille du rayon ; une station n'est
                comparée qu'aux stations de sa case et des 8 cases autour

Sur toute la France (environ 2 000 stations ouvertes, referentiel/stations_france.csv),
c'est le calcul O(n²) qui justifie Spark. Le Gold réutilise ces fonctions sur nos 22 stations.

Usage :
    python src/transformation/voisines.py                          # les deux versions, comparées et chronométrées
    python src/transformation/voisines.py --version naive --workers 2 --plan
"""
import argparse
import math
import os
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

RACINE = Path(__file__).resolve().parents[2]
STATIONS_FRANCE = RACINE / "referentiel" / "stations_france.csv"
DOSSIER_VOISINES = (RACINE / "data" / "gold" / "voisines").as_posix()

K = 3
RAYON_KM = 50.0
RAYON_TERRE_KM = 6371.0
KM_PAR_DEGRE = RAYON_TERRE_KM * math.pi / 180  # environ 111,2 km par degré de latitude

COLONNES_VOISINES = ["station", "voisine", "rang", "distance_km"]


def distance_km(lat1: F.Column, lon1: F.Column, lat2: F.Column, lon2: F.Column) -> F.Column:
    """Distance à vol d'oiseau entre deux points (formule de Haversine), en km."""
    phi1, phi2 = F.radians(lat1), F.radians(lat2)
    dphi, dlambda = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    h = F.pow(F.sin(dphi / 2), 2) + F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(dlambda / 2), 2)
    return 2 * RAYON_TERRE_KM * F.asin(F.least(F.lit(1.0), F.sqrt(h)))


def repartir(stations: DataFrame) -> DataFrame:
    """Répartit les stations sur tous les cœurs disponibles.

    Un petit fichier CSV est lu en une seule partition : sans cette étape, tout le calcul
    se ferait en une seule tâche, sur un seul cœur, quel que soit le nombre de workers.
    """
    return stations.repartition(stations.sparkSession.sparkContext.defaultParallelism * 4)


def garder_plus_proches(paires: DataFrame, k: int) -> DataFrame:
    """Classe les voisines de chaque station par distance (puis identifiant) et garde les k premières."""
    ordre = Window.partitionBy("station").orderBy("distance_km", "voisine")
    return (
        paires.withColumn("rang", F.row_number().over(ordre))
        .filter(F.col("rang") <= k)
        .select(*COLONNES_VOISINES)
    )


def voisines_naive(stations: DataFrame, k: int = K, rayon_km: float = RAYON_KM) -> DataFrame:
    """Version naïve : toutes les paires de stations sont comparées (n² - n distances)."""
    gauche = repartir(stations.select("station", F.col("latitude").alias("lat"), F.col("longitude").alias("lon")))
    droite = stations.select(
        F.col("station").alias("voisine"), F.col("latitude").alias("lat_v"), F.col("longitude").alias("lon_v")
    )
    paires = (
        gauche.crossJoin(droite)
        .filter(F.col("station") != F.col("voisine"))
        .withColumn("distance_km", distance_km(F.col("lat"), F.col("lon"), F.col("lat_v"), F.col("lon_v")))
        .filter(F.col("distance_km") <= rayon_km)
    )
    return garder_plus_proches(paires, k)


def voisines_optimisee(stations: DataFrame, k: int = K, rayon_km: float = RAYON_KM) -> DataFrame:
    """Version optimisée : découpage en cases, seules les stations de cases voisines sont comparées.

    Une case mesure au moins RAYON_KM dans les deux directions : deux stations à moins de
    RAYON_KM l'une de l'autre sont donc toujours dans la même case ou dans deux cases adjacentes.
    """
    pas_lat = rayon_km / KM_PAR_DEGRE
    # Un degré de longitude rétrécit vers le nord : on dimensionne la case sur la latitude la plus haute
    lat_max = stations.agg(F.max(F.abs("latitude"))).first()[0]
    pas_lon = rayon_km / (KM_PAR_DEGRE * math.cos(math.radians(min(lat_max + pas_lat, 89.0))))

    cases = (
        stations.withColumn("case_lat", F.floor(F.col("latitude") / pas_lat))
        .withColumn("case_lon", F.floor(F.col("longitude") / pas_lon))
    )
    gauche = repartir(cases.select(
        "station", F.col("latitude").alias("lat"), F.col("longitude").alias("lon"), "case_lat", "case_lon"
    ))
    # Chaque voisine potentielle est copiée dans sa case et les 8 cases autour (9 copies)
    decalages = F.array(*[F.lit(d) for d in (-1, 0, 1)])
    droite = (
        cases.select(
            F.col("station").alias("voisine"), F.col("latitude").alias("lat_v"), F.col("longitude").alias("lon_v"),
            "case_lat", "case_lon",
        )
        .withColumn("d_lat", F.explode(decalages))
        .withColumn("d_lon", F.explode(decalages))
        .select(
            "voisine", "lat_v", "lon_v",
            (F.col("case_lat") + F.col("d_lat")).alias("case_lat"),
            (F.col("case_lon") + F.col("d_lon")).alias("case_lon"),
        )
    )
    paires = (
        gauche.join(F.broadcast(droite), ["case_lat", "case_lon"])
        .filter(F.col("station") != F.col("voisine"))
        .withColumn("distance_km", distance_km(F.col("lat"), F.col("lon"), F.col("lat_v"), F.col("lon_v")))
        .filter(F.col("distance_km") <= rayon_km)
    )
    return garder_plus_proches(paires, k)


def lire_stations_france(spark: SparkSession, chemin: Path = STATIONS_FRANCE) -> DataFrame:
    """Stations du référentiel (par défaut les stations ouvertes de métropole) : station, latitude, longitude."""
    return (
        spark.read.option("header", True).csv(Path(chemin).as_posix(), schema=(
            "mfid STRING, nom STRING, latitude DOUBLE, longitude DOUBLE, altitude INT"
        ))
        .select(F.col("mfid").alias("station"), "latitude", "longitude")
        .filter(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    )


def creer_session(workers: str) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("voisines")
        .master(f"local[{workers}]")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def chronometrer(nom: str, voisines: DataFrame, plan: bool) -> tuple[list, float]:
    """Exécute le calcul, mesure sa durée et renvoie (lignes triées, secondes)."""
    if plan:
        print(f"\nPlan d'exécution ({nom}) :")
        voisines.explain("formatted")
    debut = time.perf_counter()
    lignes = sorted(tuple(r) for r in voisines.collect())
    duree = time.perf_counter() - debut
    print(f"{nom:<10} : {len(lignes)} voisines en {duree:.2f} s")
    return lignes, duree


def main() -> int:
    parser = argparse.ArgumentParser(description="Stations voisines (k plus proches à moins d'un rayon)")
    parser.add_argument("--version", choices=["naive", "optimisee", "les_deux"], default="les_deux")
    parser.add_argument("--k", type=int, default=K)
    parser.add_argument("--rayon", type=float, default=RAYON_KM, help="rayon maximal, en km")
    parser.add_argument("--workers", default="*", help="nombre de cœurs Spark : 1, 2, 4... ou * pour tous")
    parser.add_argument("--plan", action="store_true", help="affiche le plan d'exécution Spark")
    args = parser.parse_args()

    spark = creer_session(args.workers)
    stations = lire_stations_france(spark).cache()
    n = stations.count()
    print(f"Stations : {n} ({n * (n - 1)} paires pour la version naïve), k = {args.k}, rayon = {args.rayon} km, "
          f"workers = {args.workers}")

    resultats = {}
    if args.version in ("naive", "les_deux"):
        resultats["naive"] = chronometrer("naive", voisines_naive(stations, args.k, args.rayon), args.plan)
    if args.version in ("optimisee", "les_deux"):
        resultats["optimisee"] = chronometrer("optimisee", voisines_optimisee(stations, args.k, args.rayon), args.plan)

    identiques = True
    if len(resultats) == 2:
        (naive, t_naive), (optimisee, t_opt) = resultats["naive"], resultats["optimisee"]
        identiques = naive == optimisee
        print(f"Résultats identiques : {'oui' if identiques else 'NON'}")
        print(f"Gain de la version optimisée : x{t_naive / t_opt:.1f}")

    # La table écrite vient de la version optimisée si elle a tourné, sinon de la naïve
    lignes = resultats.get("optimisee", resultats.get("naive"))[0]
    spark.createDataFrame(lignes, "station STRING, voisine STRING, rang INT, distance_km DOUBLE") \
        .write.mode("overwrite").parquet(DOSSIER_VOISINES)
    sans_voisine = n - len({ligne[0] for ligne in lignes})
    print(f"Stations sans voisine à moins de {args.rayon} km : {sans_voisine}")
    print(f"Voisines écrites : {DOSSIER_VOISINES}")
    spark.stop()
    return 0 if identiques else 1


if __name__ == "__main__":
    sys.exit(main())