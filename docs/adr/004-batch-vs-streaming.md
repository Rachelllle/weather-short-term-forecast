# ADR 004  Ingestion en batch plutôt qu'en streaming

**Statut** : accepté
**Date** : 2026-12-09
**Portée** : couche Bronze (ingestion)

## Contexte

La couche Bronze récupère les données de l'API `climato.chom.engineering`
(endpoint `/v2/journaliere`). Il faut choisir le mode d'ingestion : traitement
par **lots** (batch) planifié, ou traitement en **flux continu** (streaming)

Faits à prendre en compte :
- la source publie des données **journalières** mises à jour une fois par jour 
- il n'existe pas de flux temps réel (pas de webhook, pas de file de messages) 
- le besoin métier (prévision de température à J+1, J+3, J+7) se calcule une
  fois par jour : aucune contrainte de latence inférieure à la journée 
- la source est un prototype hébergé, qu'il faut ménager (une requête à la fois)

## Options envisagées

| Option | Principe | Pour | Contre |
|---|---|---|---|
| **Batch planifié** | un job quotidien télécharge les nouvelles données | simple, peu coûteux, idempotent, proportionné au besoin | pas de temps réel |
| **Streaming** (Kafka/Kinesis) | consommation d'un flux en continu | latence faible | surdimensionné, plus complexe, plus cher, et **aucune source de flux disponible** |
| **Micro-batch** (toutes les heures) | lots courts et fréquents | compromis | inutile : la source ne change pas dans l'heure |

## Décision

**Ingestion en batch quotidien**, une requête par station et par année, en
Python simple (bibliothèque `requests`)

## Justification

- Les données étant journalières, le streaming n'apporterait **aucun gain** de
  latence utile, pour une complexité et un coût bien supérieurs.
- Le batch permet une ingestion **idempotente** (rejouable sans doublon) et une
  **reprise** simple après incident, deux exigences du cahier des charges.
- L'ingestion est limitée par le **réseau** (téléchargement) et par le respect
  de la source (une requête à la fois), pas par le calcul : un moteur distribué
  n'aurait ici aucun intérêt.
- Ce choix s'inscrit dans le cadre **lakehouse en batchs incrémentaux** retenu
  pour l'ensemble du projet.

## Conséquences

- Un orchestrateur (cron / Airflow…) lancera le job une fois par jour
- L'année en cours est retéléchargée à chaque exécution (données encore
  susceptibles d'évoluer) ; les années figées sont ignorées
- Si le besoin évoluait vers du temps réel, il faudrait une source de flux et
  une refonte de cette couche : non prévu à ce stade