# Coût FinOps du pipeline Gold (AWS Glue)

## Hypothèses

- Service : AWS Glue (Spark géré), 0.44 $ par DPU-heure ; 1 DPU = 4 vCPU et 16 GB.
- Job Spark : 2 DPU minimum ; job Python (Bronze) : 0.0625 DPU.
- Facturation à la seconde, 60 secondes minimum par job.
- Durée sur Glue supposée égale à la durée mesurée sur le PC (16 vCPU).
- 30 exécutions par mois (une par jour).

## Coût par exécution

| Job | Durée mesurée (s) | vCPU·h mesurés | Durée facturée (s) | Coût Glue ($) |
|---|---|---|---|---|
| Bronze (année en cours) | 14.0 | 0.004 | 60 | 0.0005 |
| Silver complet | 217.1 | 0.965 | 217 | 0.0531 |
| Silver sans changement | 16.2 | 0.072 | 60 | 0.0147 |
| Gold complet | 63.1 | 0.280 | 63 | 0.0154 |
| Gold sans changement | 15.4 | 0.068 | 60 | 0.0147 |
| Silver incrémental (nouvelles données) | 138.3 | 0.615 | 138 | 0.0338 |
| Gold incrémental (nouvelles données) | 104.8 | 0.466 | 105 | 0.0256 |
| Voisines naïves (1 cœur) | 30.0 | 0.008 | 60 | 0.0147 |
| Voisines optimisées (1 cœur) | 7.5 | 0.002 | 60 | 0.0147 |

![Durées](figures/finops_durees.png)

## Coût mensuel

| Scénario | Coût par jour ($) | Coût par mois ($) |
|---|---|---|
| Reconstruction complète chaque jour | 0.0690 | 2.07 |
| Incrémental, jour avec nouvelles données | 0.0599 | 1.80 |
| Incrémental, jour sans nouvelle donnée | 0.0298 | 0.89 |
| Proposé : vérification avant Spark (estimation) | 0.0009 | 0.03 |

![Scénarios](figures/finops_scenarios.png)
