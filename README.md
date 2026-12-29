# Weather short-term forecast

Pipeline de données météo en architecture médaillon (Bronze, Silver, Gold), construit pour prévoir la température à court terme à partir des observations d'une station.

## Source des données et licence

| Élément | Valeur |
| --- | --- |
| Source | Portail de données ouvertes Infoclimat (`https://portail.chom.engineering`) |
| Point d'accès utilisé | `https://climato.chom.engineering/v2/journaliere` |
| Licence | Licence Ouverte (Etalab) 2.0 + valeur ajoutée Infoclimat (opendata IC) |
| Attribution | Météo-France / Infoclimat |
| Station | `07486` (numéro Météo-France `38384001`) |
| Période | Du 2015-01-01 au 2026-09-29 |
| Date de récupération | 5 octobre 2026 |
| Données personnelles | Aucune : mesures météo par station, sans sujet RGPD |

La Licence Ouverte autorise la réutilisation des données à condition de citer leur source et leur date de mise à jour. Mention à reprendre dans tout rendu qui utilise ces données :

> Données : Météo-France / Infoclimat, Licence Ouverte (Etalab) 2.0, récupérées le 5 octobre 2026.

## Architecture

| Couche | Contenu | Emplacement | Script |
| --- | --- | --- | --- |
| Bronze | Réponses brutes de l'API, en JSON | `data/bronze/v2_journaliere/` | `src/ingestion/bronze.py` |
| Silver | Table contrôlée, une ligne par station et par jour, en Parquet partitionné par `annee` et `mois` | `data/silver/journaliere/` | `src/transformation/silver.py` |
| Silver (quarantaine) | Lignes INVALIDE écartées, avec leurs motifs | `data/silver/quarantaine/` | `src/transformation/silver.py` |
| Silver (bilan) | Réconciliation par batch : Bronze = Silver + doublons + quarantaine | `data/silver/bilan_batch/` | `src/transformation/silver.py` |

La couche Gold et le modèle de prévision sont en cours de construction.

Le détail des champs, des types et des règles de nettoyage est dans [docs/dictionnaire_donnees.md](docs/dictionnaire_donnees.md). Le contrat du Silver est dans [contracts/silver.odcs.yaml](contracts/silver.odcs.yaml) et le choix du format de table dans [docs/adr/ADR-002-table-format-silver.md](docs/adr/ADR-002-table-format-silver.md).

## Structure du dépôt

```
weather-short-term-forecast/
├── contracts/
│   └── silver.odcs.yaml
├── data/                      # données, non versionnées
│   ├── bronze/
│   └── silver/
├── docs/
│   ├── adr/
│   ├── dictionnaire_donnees.md
│   └── rapport_silver.tex
├── src/
│   ├── ingestion/
│   │   └── bronze.py
│   └── transformation/
│       ├── silver.py
│       └── voir_silver.py
├── tests/
│   └── test_silver.py
├── .gitignore
└── README.md
```

## Lancer le pipeline

Prérequis : Python 3, Java 17 ou 21 (exigé par PySpark 4), puis :

```
pip install pyspark requests pytest datacontract-cli
```

Depuis la racine du projet :

```
python src/ingestion/bronze.py              # API -> Bronze
python src/transformation/silver.py         # Bronze -> Silver (incrémental)
python src/transformation/silver.py --complet  # reconstruit tout le Silver
python src/transformation/voir_silver.py    # aperçu de la table Silver
python -m pytest tests -v                   # tests du Silver (contrôles, reprise, incrémental)
datacontract lint contracts/silver.odcs.yaml
```

`bronze.py` doit être lancé depuis la racine, car il écrit dans `data/bronze` par rapport au dossier courant.

## Règles de gouvernance

- **Bronze immuable** : un fichier écrit n'est jamais modifié. Une nouvelle ingestion crée un nouveau fichier horodaté.
- **Silver incrémental et reconstructible** : seuls les mois touchés par de nouveaux fichiers Bronze sont recalculés (suivi par empreinte SHA-256). `--complet` recrée tout le Silver depuis le Bronze.
- **Quarantaine** : une ligne INVALIDE (Q1 à Q3) n'entre jamais dans le Silver, elle est conservée dans `data/silver/quarantaine/`.
- **Traçabilité** : chaque ligne du Silver garde son batch (`batch_id`), sa date d'ingestion (`ingere_le`) et son fichier d'origine (`fichier_source`).
- **Données hors Git** : le dossier `data/` n'est pas versionné, seuls le code et la documentation le sont.