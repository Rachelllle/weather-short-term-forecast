# Dictionnaire de données — projet médaillon météo

Dernière mise à jour : 2026-10-07

## Source et licence

Les données viennent du portail de données ouvertes Infoclimat et sont réutilisables sous Licence Ouverte (Etalab) 2.0, avec l'attribution « Météo-France / Infoclimat ».

| Élément | Valeur |
| --- | --- |
| Point d'accès | `https://climato.chom.engineering/v2/journaliere` |
| Paramètres d'appel | `station`, `from`, `to` (la date de fin est exclue) |
| Licence | Licence Ouverte (Etalab) 2.0 + valeur ajoutée Infoclimat (opendata IC) |
| Attribution à citer | Météo-France / Infoclimat |
| Données personnelles | Aucune : ce sont des mesures météo par station, sans sujet RGPD |
| Station couverte | `07486` (numéro Météo-France `38384001`) |
| Période couverte | Du 2015-01-01 au 2026-09-29 |

## Couche Bronze

Le Bronze conserve la réponse brute de l'API, sans aucune modification, dans un fichier JSON par station, par année et par ingestion.

| Élément | Valeur |
| --- | --- |
| Emplacement | `data/bronze/v2_journaliere/station=<ic_id>/annee=<AAAA>/ingestion_<horodatage>.json` |
| Produit par | `src/ingestion/bronze.py` |
| Format | JSON, un objet par fichier |
| Règle | Un fichier écrit n'est jamais modifié. Une nouvelle ingestion crée un nouveau fichier horodaté. |
| Volume actuel | 12 fichiers (2015 à 2026), 4 290 mesures journalières |

Chaque fichier contient deux blocs : `meta_ingestion`, ajouté par le script, et `reponse_api`, la réponse de l'API telle quelle.

### Enveloppe du fichier

| Champ | Type | Description | Exemple |
| --- | --- | --- | --- |
| `meta_ingestion.source` | texte | Adresse de l'API appelée | `https://climato.chom.engineering/v2/journaliere` |
| `meta_ingestion.parametres` | objet | Paramètres de l'appel : `station`, `from`, `to` | `07486`, `2015-01-01`, `2016-01-01` |
| `meta_ingestion.ingere_le` | texte | Date et heure UTC de l'ingestion, au format AAAAMMJJTHHMMSSZ | `20261005T142113Z` |
| `reponse_api.station.query` | texte | Station demandée | `07486` |
| `reponse_api.licence` | texte | Licence des données | Licence Ouverte (Etalab) 2.0 + valeur ajoutée Infoclimat (opendata IC) |
| `reponse_api.attribution` | texte | Mention de source à citer | Météo-France / Infoclimat |
| `reponse_api.n` | entier | Nombre de mesures renvoyées | 365 |
| `reponse_api.plafond` | entier | Nombre maximal de mesures par appel | 20000 |
| `reponse_api.tronque` | booléen | Vrai si la réponse a été coupée au plafond | false |
| `reponse_api.fenetre` | objet | Premier et dernier jour réellement couverts (`debut`, `fin`) | `2015-01-01`, `2015-12-31` |
| `reponse_api.suite` | à confirmer | Rôle à confirmer dans la documentation de l'API | null |
| `reponse_api.temps_ms` | nombre | Durée de réponse de l'API, en millisecondes | 1024.7 |
| `reponse_api.mesures` | liste | Mesures journalières, décrites dans le tableau suivant | 365 éléments |

Les descriptions de `plafond` et `tronque` sont déduites du nom des champs et restent à confirmer dans la documentation de l'API.

### Mesures journalières (`reponse_api.mesures`)

| Champ | Type | Description | Exemple |
| --- | --- | --- | --- |
| `ic_id` | texte | Identifiant Infoclimat de la station | `07486` |
| `mfid` | texte | Numéro Météo-France de la station | `38384001` |
| `date` | texte | Jour de la mesure, au format AAAA-MM-JJ | `2015-01-01` |
| `tn` | nombre | Température minimale du jour, en °C | -4.4 |
| `tx` | nombre | Température maximale du jour, en °C | 2.0 |
| `tm` | nombre | Température moyenne du jour, en °C | -1.2 |
| `tntxm` | nombre | Moyenne de `tn` et `tx`, en °C | -1.2 |
| `rr` | nombre | Cumul de précipitations du jour, en mm | 0.0 |
| `n_obs` | entier | Nombre d'observations utilisées pour le jour | 48 |
| `n_obs_rejetees` | entier | Nombre d'observations écartées par le contrôle qualité de l'API | 0 |
| `statut_extremes` | texte | Statut des extrêmes fourni par l'API | `quotidien` |

Dans le fichier 2015, `tm` et `tntxm` ont la même valeur chaque jour.

## Couche Silver

Le Silver est une table Parquet contrôlée, avec une ligne par station et par jour, mise à jour de façon incrémentale à partir du Bronze.

| Élément | Valeur |
| --- | --- |
| Emplacement | `data/silver/journaliere/annee=<AAAA>/mois=<M>/` (Parquet partitionné) |
| Produit par | `src/transformation/silver.py` (PySpark) |
| Grain | Une ligne par station et par jour |
| Clé | `station` + `date` |
| Mode d'écriture | Incrémental : seuls les mois touchés par de nouveaux fichiers Bronze sont réécrits (`partitionOverwriteMode=dynamic`). `--complet` reconstruit tout. |
| Contrat | `contracts/silver.odcs.yaml` |
| Volume actuel | 4 290 lignes, 1 station, du 2015-01-01 au 2026-09-29 |

### Colonnes

| Colonne | Type | Description | Origine |
| --- | --- | --- | --- |
| `station` | string | Identifiant Infoclimat de la station (`ic_id` dans l'API) | Bronze |
| `mfid` | string | Numéro Météo-France de la station | Bronze |
| `date` | date | Jour de la mesure | Bronze, texte converti en date |
| `tn` | double | Température minimale du jour, en °C | Bronze |
| `tx` | double | Température maximale du jour, en °C | Bronze |
| `tm` | double | Température moyenne du jour, en °C | Bronze |
| `rr` | double | Cumul de précipitations du jour, en mm (vidé si négatif ou supérieur à 400) | Bronze |
| `n_obs` | long | Nombre d'observations utilisées pour le jour | Bronze |
| `n_obs_rejetees` | long | Nombre d'observations écartées par le contrôle qualité de l'API | Bronze |
| `jour_present` | boolean | Vrai si le jour existe dans le Bronze (même en quarantaine) | Calculée dans le Silver |
| `jour_complet` | boolean | Vrai si `n_obs` atteint les 5/6 des observations habituelles de la station (40 sur 48, 20 sur 24) (lu par le Gold) | Calculée dans le Silver |
| `temperatures_invalides` | boolean | Vrai si les températures du jour sont en quarantaine (Q2 ou Q3) | Calculée dans le Silver |
| `pluie_invalide` | boolean | Vrai si `rr` a été vidé (Q4) | Calculée dans le Silver |
| `qc_flag` | string | `OK` ou `SUSPECT` (`INVALIDE` va en quarantaine) | Contrôles Q1 à Q6 |
| `qc_motifs` | array\<string\> | Contrôles déclenchés, vide si `OK` | Contrôles Q1 à Q6 |
| `batch_id` | string | Batch Bronze d'origine, au format `station-année` comme le journal des batchs | Bronze |
| `ingere_le` | string | Date et heure UTC d'ingestion du fichier d'origine | `meta_ingestion.ingere_le` du Bronze |
| `fichier_source` | string | Nom du fichier Bronze d'où vient la ligne | Ajoutée à la lecture du Bronze |
| `annee`, `mois` | int | Clés de partition | Calculées depuis `date` |

`tntxm` (identique à `tm`) et `statut_extremes` ne sont pas gardées dans le Silver ; elles restent dans la quarantaine et le Bronze.

### Contrôles qualité

| Contrôle | Règle | Flag | Traitement |
| --- | --- | --- | --- |
| Q1 | `station` vide ou `date` illisible | INVALIDE | Quarantaine |
| Q2 | `tn` supérieur à `tx` | INVALIDE | Quarantaine |
| Q3 | `tn`, `tx` ou `tm` hors de [-40, 50] °C | INVALIDE | Quarantaine |
| Q4 | `rr` négatif ou supérieur à 400 mm | SUSPECT | `rr` est vidé, la ligne est gardée |
| Q5 | `tm` hors de l'intervalle [`tn`, `tx`] | SUSPECT | La ligne est gardée |
| Q6 | `tm` absent, `n_obs` inférieur aux 5/6 des observations habituelles de la station (40 sur 48, 20 sur 24), ou jour absent du Bronze | SUSPECT | La ligne est gardée (ou ajoutée vide) |

Un jour en quarantaine apparaît dans le Silver comme une ligne sans valeur (`jour_present` vrai, `temperatures_invalides` vrai pour Q2 et Q3, `SUSPECT`) : le Silver garde toujours une ligne par station et par jour.

### Autres règles de nettoyage

| Cas | Traitement |
| --- | --- |
| Même station et même jour présents plusieurs fois | Seule la ligne dont `ingere_le` est le plus récent est gardée, les autres sont comptées comme doublons |
| Jour absent entre le premier et le dernier jour d'une station | Une ligne est ajoutée avec des mesures vides, `jour_present` à faux et le motif Q6 |

### Quarantaine et bilan

| Table | Emplacement | Contenu |
| --- | --- | --- |
| Quarantaine | `data/silver/quarantaine/` (partitionnée par `annee`, `mois`) | Lignes INVALIDE telles que reçues (`date_brute`, `tntxm`, `statut_extremes` conservés), avec `qc_motifs`, `batch_id` et `fichier_source`. Une date illisible est rangée dans le mois de la fenêtre d'appel (`annee=0` si inconnue). |
| Bilan par batch | `data/silver/bilan_batch/` | Compteurs par batch et par mois : lignes lues, Silver, doublons, quarantaine, plus les lignes déclarées par l'API et les fichiers illisibles (partition `annee=0`, `mois=0`). |

Réconciliation : pour chaque batch, lignes déclarées par l'API = Silver + doublons + quarantaine. Statuts : `OK`, `ECART` (la somme ne tombe pas juste), `ILLISIBLE` (fichier JSON invalide ou sans mesures).

### État de l'incrémental

`data/silver/_etat/fichiers_traites.json` contient le SHA-256 de chaque fichier Bronze traité. Il est enregistré en dernier : après une panne, le run suivant refait les mêmes mois. Supprimer ce fichier force une reconstruction complète.

## Traçabilité

Chaque ligne du Silver permet de remonter jusqu'à l'appel d'API qui l'a produite.

1. Dans le Silver, la colonne `fichier_source` donne le nom du fichier Bronze d'origine (dans `station=<station>/annee=<AAAA>/`), et `batch_id` le batch (`station-année`).
2. Dans ce fichier, `meta_ingestion` donne l'adresse appelée, les paramètres et la date d'ingestion.
3. Avec ces paramètres, le même appel peut être relancé pour comparer la valeur avec la source.

Les lignes ajoutées pour compléter le calendrier n'ont pas de fichier d'origine : leurs colonnes `fichier_source`, `batch_id` et `ingere_le` sont vides.
