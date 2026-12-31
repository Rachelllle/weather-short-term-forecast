"""Bronze -> Silver en PySpark : table propre, contrôlée et incrémentale.

Chaque ligne du Bronze a un seul devenir :
  - silver      : ligne gardée (qc_flag OK ou SUSPECT)
  - quarantaine : ligne INVALIDE, écartée du Silver mais conservée pour analyse
  - doublon     : même station et même jour qu'une ligne plus récente

Contrôles qualité (qc_motifs) :
  Q1 clé ou date illisible                          -> INVALIDE
  Q2 tn > tx                                        -> INVALIDE
  Q3 température hors de [-40, 50] °C               -> INVALIDE
  Q4 rr négatif ou supérieur à 400 mm (rr est vidé) -> SUSPECT
  Q5 tm hors de l'intervalle [tn, tx]               -> SUSPECT
  Q6 jour incomplet : tm absent, moins des 5/6 des observations
     habituelles de la station (40 sur 48, 20 sur 24)
               ou jour absent du Bronze                       -> SUSPECT

Colonnes lues par le Gold : station, date, tn, tx, tm, rr, jour_complet.
Un jour en quarantaine reste dans le Silver comme ligne vide (jour_present vrai,
temperatures_invalides vrai pour Q2 et Q3).

Usage :
    python src/transformation/silver.py            # incrémental (seulement les nouveaux fichiers Bronze)
    python src/transformation/silver.py --complet  # reconstruction totale
"""
import argparse
import hashlib
import json
import os
import shutil
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

RACINE = Path(__file__).resolve().parents[2]
TEMPERATURES = ["tn", "tx", "tm"]  # tntxm est identique à tm : absent du Silver
TEMP_MIN, TEMP_MAX = -40.0, 50.0
PLUIE_MAX = 400.0
# Un jour est complet s'il a au moins les 5/6 des observations habituelles de sa station :
# 40 sur 48 (une toutes les 30 minutes) ou 20 sur 24 (une par heure)
PART_OBS_MIN = (5, 6)
MOTIF_FICHIER = "ingestion_*.json"

# Schéma attendu des fichiers Bronze ; _corrupt_record récupère les fichiers illisibles
SCHEMA = """
    _corrupt_record STRING,
    meta_ingestion STRUCT<ingere_le: STRING, batch_id: STRING, parametres: STRUCT<`from`: STRING>>,
    reponse_api STRUCT<n: BIGINT, mesures: ARRAY<STRUCT<
        ic_id: STRING, mfid: STRING, date: STRING,
        tn: DOUBLE, tx: DOUBLE, tm: DOUBLE, tntxm: DOUBLE, rr: DOUBLE,
        n_obs: BIGINT, n_obs_rejetees: BIGINT, statut_extremes: STRING>>>
"""

COLONNES_SILVER = [
    "station", "mfid", "date", *TEMPERATURES, "rr", "n_obs", "n_obs_rejetees",
    "jour_present", "jour_complet", "temperatures_invalides", "pluie_invalide",
    "qc_flag", "qc_motifs", "batch_id", "ingere_le", "fichier_source", "annee", "mois",
]
COLONNES_QUARANTAINE = [
    "station", "mfid", "date_brute", *TEMPERATURES, "tntxm", "rr", "n_obs", "n_obs_rejetees",
    "statut_extremes", "qc_motifs", "batch_id", "ingere_le", "fichier_source", "annee", "mois",
]


# ---------------------------------------------------------------- fichiers et état

def empreinte(chemin: Path) -> str:
    h = hashlib.sha256()
    with chemin.open("rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def lister_bronze(dossier: Path) -> dict[str, str]:
    """Chemin relatif -> empreinte SHA-256 de chaque fichier Bronze."""
    return {
        f.relative_to(dossier).as_posix(): empreinte(f)
        for f in sorted(dossier.rglob(MOTIF_FICHIER))
    }


def lire_etat(fichier: Path) -> dict[str, str]:
    if not fichier.exists():
        return {}
    return json.loads(fichier.read_text(encoding="utf-8"))["fichiers"]


def enregistrer_etat(fichier: Path, fichiers: dict[str, str]) -> None:
    """Dernière étape d'un run : sans elle, le run suivant refait les mêmes fichiers."""
    fichier.parent.mkdir(parents=True, exist_ok=True)
    temporaire = fichier.with_suffix(".tmp")
    contenu = {"mis_a_jour": datetime.now(timezone.utc).isoformat(), "fichiers": fichiers}
    temporaire.write_text(json.dumps(contenu, indent=1), encoding="utf-8")
    temporaire.replace(fichier)


def mois_de_plage(debut: date, fin: date) -> set[tuple[int, int]]:
    mois, (a, m) = set(), (debut.year, debut.month)
    while (a, m) <= (fin.year, fin.month):
        mois.add((a, m))
        a, m = (a + 1, 1) if m == 12 else (a, m + 1)
    return mois


# ---------------------------------------------------------------- lecture et contrôles

def lire_bronze(spark: SparkSession, chemins: list[str]) -> tuple[DataFrame, DataFrame]:
    """Retourne (une ligne par fichier, une ligne par mesure)."""
    brut = (
        spark.read.schema(SCHEMA)
        .option("multiLine", True)
        .option("mode", "PERMISSIVE")
        .json(chemins)
        .withColumn("chemin", F.col("_metadata.file_path"))
        # Nom du fichier seulement : le chemin complet change d'une machine à l'autre
        .withColumn("fichier_source", F.element_at(F.split("chemin", "/"), -1))
        .withColumn(
            "batch_id",
            F.coalesce(
                F.col("meta_ingestion.batch_id"),
                # même identifiant que le journal des batchs du Bronze : station-année
                F.nullif(F.regexp_replace(F.regexp_extract("chemin", r"station=([^/]+)/annee=(\d+)/", 0),
                                          r"station=([^/]+)/annee=(\d+)/", "$1-$2"), F.lit("")),
                F.col("meta_ingestion.ingere_le"),
                F.col("fichier_source"),
            ),
        )
        .cache()
    )
    fichiers = brut.select(
        "fichier_source",
        "batch_id",
        F.col("reponse_api.n").alias("lignes_declarees"),
        (F.col("_corrupt_record").isNotNull() | F.col("reponse_api.mesures").isNull()).alias("illisible"),
    )
    # explode ignore les fichiers vides ou d'un autre format (mesures absentes)
    mesures = brut.select(
        F.explode("reponse_api.mesures").alias("m"),
        F.col("meta_ingestion.ingere_le").alias("ingere_le"),
        F.col("meta_ingestion.parametres.from").alias("fenetre_debut"),
        "batch_id",
        "fichier_source",
    ).select("m.*", "ingere_le", "fenetre_debut", "batch_id", "fichier_source").withColumnRenamed("ic_id", "station")
    return fichiers, mesures


def preparer(mesures: DataFrame) -> DataFrame:
    """Convertit la date et calcule la partition : mois de la date, sinon de la fenêtre d'appel, sinon (0, 0)."""
    df = mesures.withColumn("date_brute", F.col("date")).withColumn("date", F.try_to_date("date_brute"))
    reference = F.coalesce("date", F.try_to_date("fenetre_debut"))
    return (
        df.withColumn("annee", F.coalesce(F.year(reference), F.lit(0)))
        .withColumn("mois", F.coalesce(F.month(reference), F.lit(0)))
    )


def obs_attendues(mesures: DataFrame) -> DataFrame:
    """Nombre habituel d'observations par jour de chaque station : médiane de n_obs (48 ou 24 selon la station)."""
    return (
        mesures.filter(F.col("station").isNotNull() & F.col("n_obs").isNotNull())
        .groupBy("station")
        .agg(F.percentile_approx("n_obs", 0.5).alias("n_obs_attendu"))
    )


def seuil_obs() -> F.Column:
    """Nombre minimal d'observations d'un jour complet, à partir de n_obs_attendu."""
    numerateur, denominateur = PART_OBS_MIN
    return F.col("n_obs_attendu") * numerateur / denominateur


def classer(df: DataFrame, attendues: DataFrame) -> DataFrame:
    """Ajoute devenir, qc_flag et qc_motifs à des mesures préparées (voir preparer)."""
    df = df.join(F.broadcast(attendues), "station", "left")
    cle_ko = F.col("date").isNull() | F.col("station").isNull() | (F.trim("station") == "")

    # Doublons : on garde la ligne ingérée le plus récemment
    plus_recent = Window.partitionBy("station", "date").orderBy(
        F.col("ingere_le").desc_nulls_last(), F.col("fichier_source").desc()
    )
    df = (
        df.filter(~cle_ko).withColumn("rang", F.row_number().over(plus_recent))
        .unionByName(df.filter(cle_ko).withColumn("rang", F.lit(1)))
    )

    def faux_si_nul(condition):
        return F.coalesce(condition, F.lit(False))

    hors_plage = F.lit(False)
    for colonne in TEMPERATURES:
        hors_plage = hors_plage | (F.col(colonne) < TEMP_MIN) | (F.col(colonne) > TEMP_MAX)
    controles = {
        "Q1": cle_ko,
        "Q2": faux_si_nul(F.col("tn") > F.col("tx")),
        "Q3": faux_si_nul(hors_plage),
        "Q4": faux_si_nul((F.col("rr") < 0) | (F.col("rr") > PLUIE_MAX)),
        "Q5": faux_si_nul((F.col("tm") < F.col("tn")) | (F.col("tm") > F.col("tx"))),
        "Q6": F.col("tm").isNull() | faux_si_nul(F.col("n_obs") < seuil_obs()),    }
    motifs = F.array_compact(F.array(*[F.when(c, F.lit(q)) for q, c in controles.items()]))
    invalide = controles["Q1"] | controles["Q2"] | controles["Q3"]
    return (
        df.withColumn("qc_motifs", motifs)
        .withColumn("pluie_invalide", controles["Q4"])
        .withColumn("rr", F.when(controles["Q4"], None).otherwise(F.col("rr")))
        .withColumn(
            "qc_flag",
            F.when(invalide, "INVALIDE").when(F.size("qc_motifs") > 0, "SUSPECT").otherwise("OK"),
        )
        .withColumn(
            "devenir",
            F.when(F.col("rang") > 1, "doublon").when(invalide, "quarantaine").otherwise("silver"),
        )
    )


def completer_calendrier(
    spark: SparkSession, silver: DataFrame, ecartees: DataFrame, bornes: dict, mois_cibles: set
) -> DataFrame:
    """Une ligne par jour et par station dans les mois recalculés, même sans mesure."""
    lignes = [(station, mfid, debut, fin) for station, (mfid, debut, fin) in bornes.items()]
    stations = spark.createDataFrame(lignes, "station STRING, mfid_station STRING, debut DATE, fin DATE")
    cibles = spark.createDataFrame(sorted(mois_cibles), "annee INT, mois INT")
    calendrier = (
        stations.select(
            "station", "mfid_station", F.explode(F.sequence("debut", "fin", F.expr("interval 1 day"))).alias("date")
        )
        .withColumn("annee", F.year("date"))
        .withColumn("mois", F.month("date"))
        .join(F.broadcast(cibles), ["annee", "mois"], "left_semi")
    )
    # Un jour en quarantaine garde sa trace dans le Silver : présent, mais sans valeur
    en_quarantaine = ecartees.filter(F.col("date").isNotNull()).select(
        "station", "date", F.col("qc_motifs").alias("motifs_quarantaine")
    )
    q2_q3 = F.coalesce(
        F.array_contains("motifs_quarantaine", "Q2") | F.array_contains("motifs_quarantaine", "Q3"), F.lit(False)
    )
    return (
        calendrier.join(silver.drop("annee", "mois"), ["station", "date"], "left")
        .join(en_quarantaine, ["station", "date"], "left")
        .withColumn("mfid", F.coalesce("mfid", "mfid_station"))
        .withColumn("annee", F.year("date"))
        .withColumn("mois", F.month("date"))
        .withColumn("jour_present", F.col("fichier_source").isNotNull() | F.col("motifs_quarantaine").isNotNull())
        .withColumn("jour_complet", F.coalesce(F.col("n_obs") >= seuil_obs(), F.lit(False)))        .withColumn("temperatures_invalides", q2_q3)
        .withColumn("pluie_invalide", F.coalesce("pluie_invalide", F.lit(False)))
        .withColumn("qc_flag", F.coalesce("qc_flag", F.lit("SUSPECT")))
        .withColumn(
            "qc_motifs",
            F.coalesce("qc_motifs", F.array_union(F.coalesce("motifs_quarantaine", F.array()), F.array(F.lit("Q6")))),
        )
        .select(*COLONNES_SILVER)
    )


def construire_bilan(classes: DataFrame, fichiers: DataFrame) -> DataFrame:
    """Bilan par batch et par mois ; les compteurs de fichiers sont sur la partition (0, 0)."""
    def compter(devenir):
        return F.sum((F.col("devenir") == devenir).cast("long"))

    par_mois = classes.groupBy("batch_id", "annee", "mois").agg(
        F.count("*").alias("lignes_lues"),
        compter("silver").alias("lignes_silver"),
        compter("doublon").alias("doublons"),
        compter("quarantaine").alias("quarantaine"),
        F.lit(0).cast("long").alias("lignes_declarees"),
        F.lit(0).cast("long").alias("fichiers_illisibles"),
    )
    zero = F.lit(0).cast("long")
    par_fichier = fichiers.groupBy("batch_id").agg(
        F.lit(0).alias("annee"),
        F.lit(0).alias("mois"),
        zero.alias("lignes_lues"),
        zero.alias("lignes_silver"),
        zero.alias("doublons"),
        zero.alias("quarantaine"),
        F.sum(F.coalesce("lignes_declarees", F.lit(0))).alias("lignes_declarees"),
        F.sum(F.col("illisible").cast("long")).alias("fichiers_illisibles"),
    ).select(*par_mois.columns)
    return par_mois.unionByName(par_fichier)


def reconciliation_par_batch(bilan: DataFrame) -> DataFrame:
    """Bronze (lignes déclarées par l'API) = Silver + doublons + quarantaine ; les fichiers illisibles sont signalés."""
    return (
        bilan.groupBy("batch_id")
        .agg(
            F.sum("lignes_declarees").alias("bronze"),
            F.sum("lignes_silver").alias("silver"),
            F.sum("doublons").alias("doublons"),
            F.sum("quarantaine").alias("quarantaine"),
            F.sum("fichiers_illisibles").alias("fichiers_illisibles"),
        )
        .withColumn("ecart", F.col("bronze") - F.col("silver") - F.col("doublons") - F.col("quarantaine"))
        .withColumn(
            "statut",
            F.when(F.col("fichiers_illisibles") > 0, "ILLISIBLE")
            .when(F.col("ecart") != 0, "ECART")
            .otherwise("OK"),
        )
        .orderBy("batch_id")
    )


# ---------------------------------------------------------------- exécution

def creer_session() -> SparkSession:
    # Sous Windows, « python3 » pointe parfois vers le raccourci du Microsoft Store
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("silver")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")  # petit volume : inutile d'en avoir 200
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def bornes_stations(df: DataFrame) -> dict:
    """Station -> (mfid, premier jour, dernier jour)."""
    lignes = (
        df.filter(F.col("date").isNotNull() & F.col("station").isNotNull())
        .groupBy("station")
        .agg(F.first("mfid", ignorenulls=True).alias("mfid"), F.min("date").alias("debut"), F.max("date").alias("fin"))
        .collect()
    )
    return {r["station"]: (r["mfid"], r["debut"], r["fin"]) for r in lignes}


def fusionner_bornes(anciennes: dict, nouvelles: dict) -> dict:
    fusion = dict(anciennes)
    for ic_id, (mfid, debut, fin) in nouvelles.items():
        if ic_id in fusion:
            mfid_ancien, debut_ancien, fin_ancien = fusion[ic_id]
            fusion[ic_id] = (mfid_ancien or mfid, min(debut, debut_ancien), max(fin, fin_ancien))
        else:
            fusion[ic_id] = (mfid, debut, fin)
    return fusion


def mois_a_recalculer(anciennes: dict, nouvelles: dict, mois_nouveaux: set) -> set:
    """Mois des nouvelles lignes + mois que le calendrier gagne (jours entre l'ancien et le nouveau bord)."""
    mois = set(mois_nouveaux)
    for ic_id, (_, debut, fin) in fusionner_bornes(anciennes, nouvelles).items():
        if ic_id not in anciennes:
            mois |= mois_de_plage(debut, fin)
            continue
        _, ancien_debut, ancienne_fin = anciennes[ic_id]
        if debut < ancien_debut:
            mois |= mois_de_plage(debut, ancien_debut - timedelta(days=1))
        if fin > ancienne_fin:
            mois |= mois_de_plage(ancienne_fin + timedelta(days=1), fin)
    return mois


def supprimer_partitions(dossier: Path, mois: set) -> None:
    """Le mode overwrite ne vide pas une partition qui ne reçoit plus aucune ligne : on la supprime avant."""
    for annee, m in mois:
        shutil.rmtree(dossier / f"annee={annee}" / f"mois={m}", ignore_errors=True)


def ecrire(df: DataFrame, chemin: Path, tri: list[str], complet: bool) -> None:
    (
        df.repartition("annee", "mois")
        .sortWithinPartitions(*tri)
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "static" if complet else "dynamic")
        .partitionBy("annee", "mois")
        .parquet(chemin.as_posix())
    )


def executer(spark: SparkSession, bronze: Path, silver: Path, complet: bool = False) -> dict:
    """Met à jour le Silver ; ne recalcule que les mois touchés par les nouveaux fichiers Bronze."""
    table, quarantaine = silver / "journaliere", silver / "quarantaine"
    bilan_dossier, fichier_etat = silver / "bilan_batch", silver / "_etat" / "fichiers_traites.json"

    presents = lister_bronze(bronze)
    traites = {} if complet else lire_etat(fichier_etat)
    complet = complet or not traites or not table.exists()  # sans état, on repart de zéro
    nouveaux = {f: h for f, h in presents.items() if complet or traites.get(f) != h}
    if not nouveaux:
        return {"statut": "a_jour", "fichiers_nouveaux": 0}

    def chemins(fichiers):
        return [(bronze / f).as_posix() for f in fichiers]

    _, mesures_nouvelles = lire_bronze(spark, chemins(nouveaux))
    mesures_nouvelles = preparer(mesures_nouvelles)
    mois_nouveaux = {(r["annee"], r["mois"]) for r in mesures_nouvelles.select("annee", "mois").distinct().collect()}
    bornes_nouvelles = bornes_stations(mesures_nouvelles)

    # Bornes lues avant toute écriture : Spark refuse de réécrire un dossier qu'il lit encore
    bornes_anciennes = {} if complet else bornes_stations(spark.read.parquet(table.as_posix()))
    cibles = mois_a_recalculer(bornes_anciennes, bornes_nouvelles, mois_nouveaux)
    bornes = fusionner_bornes(bornes_anciennes, bornes_nouvelles)

    # Tout le Bronze est relu : le dédoublonnage d'un mois a besoin de toutes ses lignes
    fichiers, mesures = lire_bronze(spark, chemins(presents))
    mesures = preparer(mesures)
    # Calculé sur tout le Bronze : le seuil d'une station ne dépend pas des mois recalculés
    attendues = obs_attendues(mesures)
    cibles_df = spark.createDataFrame(sorted(cibles), "annee INT, mois INT")
    classes = classer(mesures.join(F.broadcast(cibles_df), ["annee", "mois"], "left_semi"), attendues).cache()
    gardees = classes.filter("devenir = 'silver'")
    ecartees = classes.filter("devenir = 'quarantaine'")
    ecrire(completer_calendrier(spark, gardees, ecartees, bornes, cibles), table, ["station", "date"], complet)

    if complet:
        shutil.rmtree(quarantaine, ignore_errors=True)
    else:
        supprimer_partitions(quarantaine, cibles)
    ecartees.select(*COLONNES_QUARANTAINE).repartition("annee", "mois").write.mode("append").partitionBy(
        "annee", "mois"
    ).parquet(quarantaine.as_posix())

    # La partition (0, 0) du bilan décrit les fichiers : elle est réécrite à chaque run
    ecrire(construire_bilan(classes, fichiers), bilan_dossier, ["batch_id"], complet)
    enregistrer_etat(fichier_etat, presents if complet else {**traites, **nouveaux})
    return {"statut": "complet" if complet else "incremental", "fichiers_nouveaux": len(nouveaux), "mois": sorted(cibles)}


def afficher_bilan(spark: SparkSession, silver: Path) -> bool:
    """Affiche la réconciliation par batch ; retourne False si un batch n'est pas OK."""
    bilan = reconciliation_par_batch(spark.read.parquet((silver / "bilan_batch").as_posix()))
    bilan.show(50, truncate=False)
    return bilan.filter("statut != 'OK'").count() == 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze -> Silver")
    parser.add_argument("--bronze", type=Path, default=RACINE / "data" / "bronze")
    parser.add_argument("--silver", type=Path, default=RACINE / "data" / "silver")
    parser.add_argument("--complet", action="store_true", help="reconstruit tout le Silver")
    args = parser.parse_args()
    if not args.bronze.is_dir():
        raise SystemExit(f"Dossier {args.bronze} introuvable : lance d'abord l'ingestion Bronze.")

    spark = creer_session()
    resultat = executer(spark, args.bronze, args.silver, args.complet)
    print(f"Mode : {resultat['statut']}, nouveaux fichiers Bronze : {resultat['fichiers_nouveaux']}")
    if resultat["statut"] == "a_jour":
        spark.stop()
        return
    print(f"Mois recalculés : {len(resultat['mois'])}")
    silver = spark.read.parquet((args.silver / "journaliere").as_posix())
    print("Répartition qc_flag :")
    silver.groupBy("qc_flag").count().orderBy("qc_flag").show()
    print("Réconciliation par batch (Bronze = Silver + doublons + quarantaine) :")
    ok = afficher_bilan(spark, args.silver)
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
