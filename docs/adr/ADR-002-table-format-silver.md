# ADR-002 : format de table du Silver (Parquet, Iceberg ou Delta)

- Statut : accepté
- Date : 2026-12-29
- Décideur : responsable Silver

## Contexte

Le Silver doit être incrémental : une correction historique ne doit recalculer que les mois concernés. Il doit aussi pouvoir être relu par la couche Gold sans état partagé, et rester reconstructible depuis le Bronze immuable.

Volume actuel : environ 4 300 lignes par station, une station, soit moins de 1 Mo. Le projet tourne en local avec PySpark (`local[*]`), sans catalogue ni métastore.

## Options

| Critère | Parquet partitionné | Apache Iceberg | Delta Lake |
| --- | --- | --- | --- |
| Écriture incrémentale | `partitionOverwriteMode=dynamic` : réécrit seulement les partitions touchées | `MERGE` ou `INSERT OVERWRITE` natifs | `MERGE` natif |
| Atomicité d'un run | Non : une panne peut laisser des partitions à moitié écrites | Oui, par snapshot | Oui, par journal de transactions |
| Historique et retour arrière | Non | Oui (time travel) | Oui (time travel) |
| Évolution du schéma | Manuelle | Native | Native |
| Dépendances | Aucune | Catalogue + JAR Spark | JAR Spark |
| Lisible par tous les outils | Oui | Oui, selon le moteur | Oui, selon le moteur |
| Adapté à moins de 1 Go | Oui | Surdimensionné | Surdimensionné |

## Décision

On garde **Parquet partitionné par `annee` et `mois`**, écrit avec `partitionOverwriteMode=dynamic`.

Pour compenser l'absence de transactions :

1. Chaque run ne recalcule que les mois touchés par les nouveaux fichiers Bronze, et l'écriture est idempotente : relancer le même run donne le même résultat.
2. L'état des fichiers traités (`data/silver/_etat/fichiers_traites.json`, SHA-256 de chaque fichier) n'est enregistré qu'à la toute fin. Après une panne, le run suivant refait les mêmes partitions.
3. La quarantaine supprime ses partitions touchées avant d'écrire, car le mode `overwrite` ne vide pas une partition qui ne reçoit plus aucune ligne.
4. Le Silver reste reconstructible à tout moment avec `--complet`.

Ces mécanismes sont vérifiés par `tests/test_silver.py` (correction historique, panne avant l'enregistrement de l'état, ré-ingestion d'un même contenu).

## Conséquences

- Aucune dépendance supplémentaire, relecture directe par la couche Gold et les notebooks.
- Pas de lecture cohérente pendant une écriture : un lecteur qui arrive en plein run peut voir un mois ancien et un mois nouveau. Acceptable en batch quotidien.
- Pas de time travel : l'historique vient du Bronze, qui est immuable.

## Quand reconsidérer

Passer à Iceberg ou Delta si l'un de ces cas arrive :

- plusieurs écrivains simultanés sur le Silver ;
- besoin de lectures cohérentes pendant les écritures (flux ou consommateurs temps réel) ;
- besoin d'audit par version ou de retour arrière sans repasser par le Bronze ;
- passage à des centaines de stations, où la réécriture de partitions entières devient plus coûteuse qu'un `MERGE` ligne à ligne.
