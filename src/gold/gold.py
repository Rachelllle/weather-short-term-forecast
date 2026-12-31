"""Silver -> Gold en PySpark : jeu d'apprentissage pour la prévision de tm à J+1, J+3 et J+7.

Gold incrémental : seuls les mois touchés par une modification du Silver sont recalculés.
  - chaque mois du Silver (partition annee/mois) a une empreinte (noms et tailles de ses fichiers) ;
    le Gold garde celles déjà traitées dans data/gold/_etat/silver_traite.json ;
  - une ligne du Gold dépend de 7 jours avant (retards) et de 7 jours après (cibles) : on réécrit
    les mois modifiés et leurs mois voisins, en lisant un mois de contexte de plus de chaque côté ;
  - un mois modifié de la période d'entraînement change la normale saisonnière, utilisée par toutes
    les lignes : le Gold est alors recalculé entièrement.

Reprise après arrêt : l'état est écrit en dernier, de façon atomique. Après un arrêt en cours de
calcul, la relance refait les mêmes mois et remplace leurs partitions : le résultat est identique
(hors colonne genere_le, qui date chaque génération).

Usage :
    python src/gold/gold.py            # incrémental
    python src/gold/gold.py --complet  # reconstruction totale
"""
import argparse
import hashlib
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import voisines as vs  # src/gold/voisines.py : calcul des k plus proches voisines

RACINE = Path(__file__).resolve().parents[2]
DOSSIER_SILVER = RACINE / "data" / "silver" / "journaliere"
DOSSIER_GOLD = RACINE / "data" / "gold" / "jeu_apprentissage"
FICHIER_ETAT = RACINE / "data" / "gold" / "_etat" / "silver_traite.json"
STATIONS = RACINE / "referentiel" / "stations.csv"  # coordonnées de nos stations

HORIZONS = [1, 3, 7]          # jours de prévision
RETARDS_TM = [1, 2, 3, 7]     # tm à J-1, J-2, J-3, J-7
FENETRES_TM = [3, 7]          # moyennes glissantes de tm (jours)

# Découpage chronologique par année du jour J
ANNEES_SPLIT = {
    "train": (2015, 2023),
    "validation": (2024, 2024),
    "test": (2025, 2025),         # verrouillé : évaluation finale uniquement
    "test_2026": (2026, 2026),    # second jeu de test
}
ANNEES_NORMALE = ANNEES_SPLIT["train"]  # la normale n'utilise que l'entraînement


def colonne_split(col_date: str) -> F.Column:
    """Renvoie le nom de la période (train, validation, test, test_2026) d'une date."""
    annee = F.year(col_date)
    expr = F.lit(None).cast("string")
    for nom, (debut, fin) in reversed(list(ANNEES_SPLIT.items())):
        expr = F.when(annee.between(debut, fin), nom).otherwise(expr)
    return expr


# ---------------------------------------------------------------- état et mois à recalculer

def empreintes_silver(silver: Path) -> dict[str, str]:
    """'annee=AAAA/mois=M' -> empreinte des fichiers Parquet de ce mois du Silver."""
    empreintes = {}
    for dossier in sorted(silver.glob("annee=*/mois=*")):
        fichiers = sorted((f.name, f.stat().st_size) for f in dossier.glob("*.parquet"))
        if fichiers:
            cle = f"{dossier.parent.name}/{dossier.name}"
            empreintes[cle] = hashlib.sha256(json.dumps(fichiers).encode("utf-8")).hexdigest()
    return empreintes


def lire_etat(fichier: Path) -> dict[str, str]:
    if not fichier.exists():
        return {}
    return json.loads(fichier.read_text(encoding="utf-8"))["silver"]


def enregistrer_etat(fichier: Path, empreintes: dict[str, str]) -> None:
    """Dernière étape d'un run : sans elle, le run suivant refait les mêmes mois."""
    fichier.parent.mkdir(parents=True, exist_ok=True)
    temporaire = fichier.with_suffix(".tmp")
    contenu = {"mis_a_jour": datetime.now(timezone.utc).isoformat(), "silver": empreintes}
    temporaire.write_text(json.dumps(contenu, indent=1), encoding="utf-8")
    temporaire.replace(fichier)


def mois_de_cle(cle: str) -> tuple[int, int]:
    annee, mois = cle.split("/")
    return int(annee.split("=")[1]), int(mois.split("=")[1])


def elargir(mois: set[tuple[int, int]], marge: int) -> set[tuple[int, int]]:
    """Ajoute à chaque mois les `marge` mois d'avant et d'après."""
    resultat = set()
    for annee, m in mois:
        index = annee * 12 + (m - 1)
        for decalage in range(-marge, marge + 1):
            resultat.add(divmod(index + decalage, 12))
    return {(a, m + 1) for a, m in resultat}


def filtrer_mois(df: DataFrame, mois: set[tuple[int, int]]) -> DataFrame:
    spark = df.sparkSession
    liste = spark.createDataFrame(sorted(mois), "annee_f INT, mois_f INT")
    return df.join(
        F.broadcast(liste),
        (F.year("date") == F.col("annee_f")) & (F.month("date") == F.col("mois_f")),
        "left_semi",
    )


# ---------------------------------------------------------------- calcul du Gold

def lire_silver(spark: SparkSession, silver: Path) -> DataFrame:
    df = spark.read.parquet(silver.as_posix()).withColumn("date", F.to_date("date"))
    partiel = ~F.col("jour_complet")
    for colonne in ["tn", "tx", "tm", "rr"]:
        df = df.withColumn(colonne, F.when(partiel, None).otherwise(F.col(colonne)))
    return df.select("station", "date", "tn", "tx", "tm", "rr")


def calculer_normale(df: DataFrame) -> DataFrame:
    debut, fin = ANNEES_NORMALE
    return (
        df.filter(F.year("date").between(debut, fin))
        .groupBy("station", F.date_format("date", "MM-dd").alias("jour_annee"))
        .agg(F.avg("tm").alias("normale_tm"))
    )


def calculer_voisines(spark: SparkSession, toutes: DataFrame, df: DataFrame, stations: Path) -> DataFrame:
    """tm des voisines au jour J : moyenne pondérée par l'inverse de la distance et nombre de voisines disponibles.

    Les voisines sont les K stations les plus proches à moins de RAYON_KM (voir voisines.py),
    cherchées parmi toutes les stations du Silver (`toutes`) : en incrémental, elles restent
    les mêmes que dans un calcul complet. Leur tm est lue dans les mois traités (`df`).
    """
    coordonnees = (
        spark.read.option("header", True)
        .csv(stations.as_posix(), schema="station STRING, mfid STRING, nom STRING, latitude DOUBLE, longitude DOUBLE, altitude INT")
        .join(toutes.select("station").distinct(), "station", "left_semi")
        .select("station", "latitude", "longitude")
    )
    voisines = vs.voisines_optimisee(coordonnees, vs.K, vs.RAYON_KM)
    tm_voisines = df.select(
        F.col("station").alias("voisine"), "date", F.col("tm").alias("tm_voisine")
    ).filter(F.col("tm_voisine").isNotNull())
    poids = 1 / F.col("distance_km")
    return (
        voisines.join(tm_voisines, "voisine")
        .groupBy("station", "date")
        .agg(
            (F.sum(F.col("tm_voisine") * poids) / F.sum(poids)).alias("tm_voisines_moy"),
            F.count("tm_voisine").alias("nb_voisines_dispo"),
        )
    )


def construire_gold(df: DataFrame, normale: DataFrame, voisines: DataFrame) -> DataFrame:
    # Le Silver a un calendrier complet : un décalage d'une ligne = un jour
    par_station = Window.partitionBy("station").orderBy("date")

    # 1. Variables d'entrée : uniquement J et le passé
    for k in RETARDS_TM:
        df = df.withColumn(f"tm_j_moins_{k}", F.lag("tm", k).over(par_station))
    for n in FENETRES_TM:
        fenetre = par_station.rowsBetween(-(n - 1), 0)
        complete = F.count("tm").over(fenetre) == n  # on exige les n jours renseignés
        df = df.withColumn(f"tm_moy_{n}j", F.when(complete, F.avg("tm").over(fenetre)))
    angle = 2 * 3.141592653589793 * F.dayofyear("date") / 365.25
    df = df.withColumn("jour_sin", F.sin(angle)).withColumn("jour_cos", F.cos(angle))

    # tm des voisines au jour J (vide si aucune voisine n'a de valeur ce jour-là)
    df = df.join(voisines, ["station", "date"], "left")

    # Écart à la normale du jour J, amplitude, pluie cumulée sur 3 jours
    df = (
        df.withColumn("jour_annee", F.date_format("date", "MM-dd"))
        .join(normale, ["station", "jour_annee"], "left")
        .withColumn("ecart_normale", F.col("tm") - F.col("normale_tm"))
        .drop("jour_annee", "normale_tm")
        .withColumn("amplitude", F.col("tx") - F.col("tn"))
        .withColumn(
            "rr_3j",
            F.when(
                F.count("rr").over(par_station.rowsBetween(-2, 0)) == 3,  # on exige les 3 jours
                F.sum("rr").over(par_station.rowsBetween(-2, 0)),
            ),
        )
    )
    # 2. Cibles et normale saisonnière de chaque date cible
    for h in HORIZONS:
        df = (
            df.withColumn(f"cible_tm_j{h}", F.lead("tm", h).over(par_station))
            .withColumn("jour_annee", F.date_format(F.date_add("date", h), "MM-dd"))
            .join(normale, ["station", "jour_annee"], "left")
            .withColumnRenamed("normale_tm", f"ref_normale_j{h}")
            .drop("jour_annee")
        )

    # 3. Référence persistance : la valeur future est égale à tm du jour J
    df = df.withColumn("ref_persistance", F.col("tm"))

    # 4. Découpage : on retire les lignes dont la cible J+7 tombe dans la période suivante
    h_max = max(HORIZONS)
    df = (
        df.withColumn("split", colonne_split("date"))
        .withColumn("split_cible", colonne_split(F.date_add("date", h_max)))
        .filter(F.col("split").isNotNull() & (F.col("split") == F.col("split_cible")))
        .drop("split_cible")
    )

    # 5. Lignes exploitables : toutes les variables, cibles et références renseignées
    variables = (
        ["tm", "tn", "tx", "rr"]
        + [f"tm_j_moins_{k}" for k in RETARDS_TM]
        + [f"tm_moy_{n}j" for n in FENETRES_TM]
        + ["jour_sin", "jour_cos"]
        + ["ecart_normale", "amplitude", "rr_3j"]
        + ["tm_voisines_moy", "nb_voisines_dispo"]
    )
    cibles = [f"cible_tm_j{h}" for h in HORIZONS]
    references = ["ref_persistance"] + [f"ref_normale_j{h}" for h in HORIZONS]
    df = df.dropna(subset=variables + cibles + references)

    return df.select(
        "station", "date", "split", *variables, *cibles, *references,
        F.current_timestamp().alias("genere_le"),
        F.year("date").alias("annee"), F.month("date").alias("mois"),
    )


# ---------------------------------------------------------------- exécution

def creer_session() -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("gold")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")  # petit volume
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def executer(spark: SparkSession, silver: Path = DOSSIER_SILVER, gold: Path = DOSSIER_GOLD,
             etat: Path = FICHIER_ETAT, stations: Path = STATIONS, complet: bool = False) -> dict:
    """Met à jour le Gold ; ne recalcule que les mois touchés par une modification du Silver."""
    actuel = empreintes_silver(silver)
    if not actuel:
        raise SystemExit(f"Aucune partition trouvée dans {silver} : lance d'abord silver.py.")
    ancien = {} if complet else lire_etat(etat)
    raison = "demandé" if complet else ""
    if not complet and (not ancien or not gold.exists()):
        complet, raison = True, "premier lancement"
    modifies = {mois_de_cle(c) for c in set(actuel) | set(ancien) if actuel.get(c) != ancien.get(c)}
    if not complet and not modifies:
        return {"statut": "a_jour", "mois": []}
    debut, fin = ANNEES_NORMALE
    if not complet and any(debut <= annee <= fin for annee, _ in modifies):
        complet, raison = True, "la normale saisonnière change"

    toutes = lire_silver(spark, silver).cache()
    normale = calculer_normale(toutes)  # toujours sur tout l'entraînement
    if complet:
        a_lire, a_ecrire = toutes, None
    else:
        a_ecrire = elargir(modifies, 1)                    # mois modifiés et leurs voisins
        a_lire = filtrer_mois(toutes, elargir(modifies, 2))  # + un mois de contexte de chaque côté
    resultat = construire_gold(a_lire, normale, calculer_voisines(spark, toutes, a_lire, stations))
    if not complet:
        resultat = filtrer_mois(resultat, a_ecrire)
        # Un mois qui ne reçoit plus aucune ligne garderait ses anciennes données : on le vide avant
        for annee, mois in a_ecrire:
            shutil.rmtree(gold / f"annee={annee}" / f"mois={mois}", ignore_errors=True)

    (
        resultat.repartition("annee", "mois")
        .sortWithinPartitions("station", "date")
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "static" if complet else "dynamic")
        .partitionBy("annee", "mois")
        .parquet(gold.as_posix())
    )
    enregistrer_etat(etat, actuel)
    toutes.unpersist()
    return {
        "statut": "complet" if complet else "incremental",
        "raison": raison,
        "mois": [] if complet else sorted(a_ecrire),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Silver -> Gold")
    parser.add_argument("--complet", action="store_true", help="reconstruit tout le Gold")
    args = parser.parse_args()

    spark = creer_session()
    resultat = executer(spark, complet=args.complet)
    if resultat["statut"] == "a_jour":
        print("Gold déjà à jour : aucun mois du Silver n'a changé.")
        spark.stop()
        return
    if resultat["statut"] == "complet":
        print(f"Mode : complet ({resultat['raison']})")
    else:
        mois = ", ".join(f"{a}-{m:02d}" for a, m in resultat["mois"])
        print(f"Mode : incrémental, mois recalculés : {mois}")

    gold = spark.read.parquet(DOSSIER_GOLD.as_posix())
    bilan = (
        gold.groupBy("split")
        .agg(F.count("*").alias("lignes"), F.min("date").alias("debut"), F.max("date").alias("fin"))
        .orderBy("debut")
        .collect()
    )
    print(f"Stations dans le Gold : {gold.select('station').distinct().count()}")
    for b in bilan:
        print(f"  {b['split']:<10} : {b['lignes']} lignes du {b['debut']} au {b['fin']}")
    print(f"Gold écrit : {DOSSIER_GOLD}")
    spark.stop()


if __name__ == "__main__":
    main()