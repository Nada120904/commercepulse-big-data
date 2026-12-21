# Contrat du modèle de prédiction des retards

Ce document est le contrat entre l'entraînement (batch, Hafssa) et l'inférence (streaming, Nada).
Il est à mettre à jour à chaque nouvelle version du modèle.

## Emplacement (HDFS)

| Élément | Chemin |
|---|---|
| Pipeline Spark ML sauvegardé | `hdfs://namenode:8020/commercepulse/models/late_delivery/<version>/model` |
| Métriques et paramètres (JSON) | `.../<version>/metrics_json` |
| Prédictions sur le jeu de test | `.../<version>/test_predictions` |

Version actuelle : `v1` (à compléter après l'entraînement sur l'archive réelle).

## Entrée attendue par le modèle

Un DataFrame avec **uniquement des informations connues à l'achat** (événement `order_placed`) :

| Colonne | Type attendu |
|---|---|
| `customer_state`, `seller_state`, `product_category`, `payment_type` | texte (valeur manquante ou inconnue acceptée) |
| `n_items`, `n_sellers`, `installments`, `purchase_hour`, `purchase_dow`, `promised_days` | nombre |
| `price_total`, `freight_total`, `weight_total_g`, `volume_total_cm3`, `distance_km` | nombre décimal (valeur manquante acceptée) |

Les colonnes `order_id` et `seller_id` peuvent être présentes (elles ne sont pas utilisées par le modèle).
Le pipeline contient lui-même les conversions de type, l'imputation des valeurs manquantes,
l'encodage des catégories et la mise à l'échelle : **aucune préparation à refaire dans le streaming**.
Il ne faut fournir ni `label`, ni `is_late`, ni `weight`.

## Sortie

- `probability` : vecteur `[P(à l'heure), P(retard)]`. La probabilité de retard est `probability[1]`.
- Décision : retard prédit si `probability[1] >= seuil`, avec le **seuil indiqué dans `metrics.json`**
  (champ `threshold`). Le seuil n'est pas 0,5 : il est choisi sur la validation pour maximiser le F1
  de la classe « retard » (les classes sont déséquilibrées et pondérées à l'entraînement).

## Utilisation dans le job streaming

```python
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

model = PipelineModel.load("hdfs://namenode:8020/commercepulse/models/late_delivery/v1/model")  # une seule fois, au démarrage
THRESHOLD = 0.60  # seuil valide du modele v1

scored = (model.transform(events_df)          # events_df : événements order_placed parsés
          .withColumn("late_probability", vector_to_array("probability")[1])
          .withColumn("predicted_late", (F.col("late_probability") >= THRESHOLD).cast("int")))
```

## Limites connues

- Le modèle ne connaît que les catégories et les États vus à l'entraînement (les nouvelles valeurs sont
  regroupées dans une catégorie « inconnue »).
- Il est entraîné sur 2017-2018 ; une dérive dans le temps (saisonnalité, grèves, Black Friday) peut dégrader
  ses performances : l'évaluation se fait sur les mois les plus récents.


## Caracteristiques du modele v1

| Parametre | Valeur |
|---|---|
| Version | v1 |
| Algorithme | logistic_regression |
| Date entrainement | 2026-11-28T10:23:28.877940+00:00 |
| regParam | 0.01 |
| elasticNetParam | 0.5 |
| Seuil | 0.60 |
| Framework | Spark MLlib 3.5.9 |
| Archive source | /commercepulse/archive |

## Performances sur le jeu de test

| Metrique | Valeur |
|---|---|
| auc_roc | 0.6817 |
| auc_pr | 0.084 |
| tp | 441 |
| fp | 5348 |
| fn | 674 |
| tn | 18889 |
| precision | 0.0762 |
| recall | 0.3955 |
| f1 | 0.1278 |
| accuracy | 0.7625 |


## Limites et recommandations

- Precision faible et nombre important de faux positifs.
- Retards a courte distance souvent non detectes.
- Risque de derive temporelle.
- Le score de retard ne constitue pas une probabilite calibree.
- Le seuil a ete choisi avant le reentrainement final.
- Le modele est destine a une demonstration academique.
- Une nouvelle validation independante est recommandee.

## Integration Batch / Streaming

Le modele et ses metriques doivent etre charges au demarrage.

Le seuil officiel est disponible dans le champ threshold
du fichier metrics_v1.json et dans metrics_json sur HDFS.

Les artefacts HDFS ne sont pas transferes par GitHub.
Le modele v1 doit etre disponible dans le HDFS du membre
responsable du streaming.

Analyse des erreurs : batch/notebooks/03_analyse_erreurs.ipynb

Resultats agreges : docs/ml_analysis/
