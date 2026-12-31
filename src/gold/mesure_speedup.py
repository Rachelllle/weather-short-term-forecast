"""Mesure du speedup du calcul des voisines selon le nombre de workers Spark (1 à N cœurs).

Pour chaque nombre de workers, on relance une session Spark locale (local[N]) et on chronomètre
les deux versions du calcul des voisines (naïve et optimisée, voir voisines.py) sur tous les
postes Météo-France de métropole, ouverts ou fermés (referentiel/postes_france.csv, environ
14 000 stations, soit près de 200 millions de paires pour la version naïve).

  - un premier calcul d'échauffement n'est pas compté (démarrage de la JVM, compilation) ;
  - chaque mesure est répétée et on garde la médiane ;
  - le calcul est déclenché par une écriture « noop » : tout est calculé, rien n'est écrit,
    ce qui évite de mesurer le rapatriement des résultats vers le driver.

Speedup = temps avec 1 worker / temps avec N workers. Efficacité = speedup / N.

Produit :
    data/gold/mesures/speedup_voisines.csv   (une ligne par version et nombre de workers)
    docs/figures/speedup_voisines.png        (courbe de speedup)
    docs/plans/plan_voisines_naive.txt       (plan d'exécution Spark, à annoter)
    docs/plans/plan_voisines_optimisee.txt

Usage :
    python src/gold/mesure_speedup.py                        # 1, 2, 4... jusqu'au nombre de cœurs du PC
    python src/gold/mesure_speedup.py --workers 1 2 4 8 --repetitions 5
"""
import argparse
import contextlib
import csv
import io
import os
import statistics
import sys
import time
from pathlib import Path

import voisines as vs  # src/gold/voisines.py

RACINE = vs.RACINE
POSTES_FRANCE = RACINE / "referentiel" / "postes_france.csv"
FICHIER_MESURES = RACINE / "data" / "gold" / "mesures" / "speedup_voisines.csv"
FIGURE = RACINE / "docs" / "figures" / "speedup_voisines.png"
DOSSIER_PLANS = RACINE / "docs" / "plans"

VERSIONS = {"naive": vs.voisines_naive, "optimisee": vs.voisines_optimisee}
COULEURS = {"naive": "#257de0", "optimisee": "#f47230"}  # palette de référence, couleurs 1 et 2
LIBELLES = {"naive": "Naïve", "optimisee": "Optimisée"}


def workers_par_defaut() -> list[int]:
    """1, 2, 4, 8... jusqu'au nombre de cœurs du PC, qui est toujours inclus."""
    coeurs = os.cpu_count() or 1
    liste, n = [], 1
    while n < coeurs:
        liste.append(n)
        n *= 2
    return liste + [coeurs]


def chronometrer(calcul, repetitions: int) -> float:
    """Médiane des durées (secondes) d'un calcul complet, après un échauffement non compté."""
    calcul.write.format("noop").mode("overwrite").save()  # échauffement
    durees = []
    for _ in range(repetitions):
        debut = time.perf_counter()
        calcul.write.format("noop").mode("overwrite").save()
        durees.append(time.perf_counter() - debut)
    return statistics.median(durees)


def enregistrer_plan(version: str, calcul) -> Path:
    """Écrit le plan d'exécution physique (format détaillé) dans docs/plans/."""
    DOSSIER_PLANS.mkdir(parents=True, exist_ok=True)
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        calcul.explain("formatted")
    chemin = DOSSIER_PLANS / f"plan_voisines_{version}.txt"
    chemin.write_text(tampon.getvalue(), encoding="utf-8")
    return chemin


def tracer(mesures: list[dict], n_stations: int) -> None:
    """Courbe du speedup selon le nombre de workers, avec la droite du speedup idéal."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    workers = sorted({m["workers"] for m in mesures})
    fig, ax = plt.subplots(figsize=(7.5, 4.8), dpi=150)
    ax.plot(workers, workers, linestyle="--", linewidth=1.5, color="#9c9c9c")
    ax.annotate("Idéal", (workers[-1], workers[-1]), textcoords="offset points", xytext=(6, 0),
                va="center", color="#666666", fontsize=9)
    for version in VERSIONS:
        points = sorted((m["workers"], m["speedup"]) for m in mesures if m["version"] == version)
        if not points:
            continue
        x, y = zip(*points)
        ax.plot(x, y, marker="o", markersize=7, linewidth=2, color=COULEURS[version],
                markeredgecolor="white", markeredgewidth=1.5)
        ax.annotate(f"{LIBELLES[version]} (x{y[-1]:.1f})", (x[-1], y[-1]), textcoords="offset points",
                    xytext=(6, 0), va="center", color="#191919", fontsize=9)
    ax.set_xticks(workers)
    ax.set_xlabel("Nombre de workers (cœurs Spark)", color="#666666")
    ax.set_ylabel("Speedup (temps à 1 worker / temps à N)", color="#666666")
    ax.set_title(f"Calcul des voisines : speedup selon le nombre de workers ({n_stations} stations)",
                 fontsize=11, color="#191919", loc="left")
    ax.grid(axis="y", color="#e6e6e6", linewidth=0.8)
    for cote in ("top", "right"):
        ax.spines[cote].set_visible(False)
    for cote in ("left", "bottom"):
        ax.spines[cote].set_color("#cccccc")
    ax.tick_params(colors="#666666")
    ax.set_xlim(left=min(workers) - 0.3, right=max(workers) * 1.25 + 0.5)
    ax.set_ylim(bottom=0)
    fig.tight_layout()
    FIGURE.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIGURE)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(description="Speedup du calcul des voisines selon le nombre de workers")
    parser.add_argument("--workers", type=int, nargs="+", default=workers_par_defaut())
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--fichier", type=Path, default=POSTES_FRANCE, help="référentiel des stations")
    args = parser.parse_args()
    workers = sorted(set(args.workers))

    mesures, n_stations = [], 0
    for n in workers:
        spark = vs.creer_session(str(n))
        stations = vs.lire_stations_france(spark, args.fichier).cache()
        n_stations = stations.count()
        for version, fonction in VERSIONS.items():
            calcul = fonction(stations)
            duree = chronometrer(calcul, args.repetitions)
            mesures.append({"version": version, "workers": n, "temps_s": duree})
            print(f"workers = {n:<3} {version:<10} : {duree:.2f} s")
            if n == workers[-1]:
                enregistrer_plan(version, calcul)
        spark.stop()

    # Speedup et efficacité par rapport au plus petit nombre de workers mesuré (1 par défaut)
    for version in VERSIONS:
        base = next(m["temps_s"] for m in mesures if m["version"] == version and m["workers"] == workers[0])
        for m in mesures:
            if m["version"] == version:
                m["speedup"] = base / m["temps_s"]
                m["efficacite"] = m["speedup"] / (m["workers"] / workers[0])

    FICHIER_MESURES.parent.mkdir(parents=True, exist_ok=True)
    with FICHIER_MESURES.open("w", newline="", encoding="utf-8") as f:
        ecrivain = csv.DictWriter(f, fieldnames=["version", "workers", "temps_s", "speedup", "efficacite"])
        ecrivain.writeheader()
        for m in mesures:
            ecrivain.writerow({k: round(v, 4) if isinstance(v, float) else v for k, v in m.items()})
    tracer(mesures, n_stations)

    print(f"\n{n_stations} stations, médiane de {args.repetitions} mesures")
    print(f"{'version':<10} {'workers':>7} {'temps (s)':>10} {'speedup':>8} {'efficacité':>10}")
    for m in sorted(mesures, key=lambda m: (m["version"], m["workers"])):
        print(f"{m['version']:<10} {m['workers']:>7} {m['temps_s']:>10.2f} {m['speedup']:>8.2f} {m['efficacite']:>10.0%}")
    print(f"\nMesures : {FICHIER_MESURES.relative_to(RACINE)}")
    print(f"Courbe  : {FIGURE.relative_to(RACINE)}")
    print(f"Plans   : {DOSSIER_PLANS.relative_to(RACINE)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())