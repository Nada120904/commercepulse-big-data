# Cible et fuite de données

## Moment de la prédiction

La prédiction est faite **à l'achat** (événement `order_placed`). Seules les informations
disponibles à ce moment-là peuvent servir de variables explicatives.

## Définition de la cible `is_late`

- `is_late = 1` si `order_delivered_customer_date` > `order_estimated_delivery_date`
  (comparaison **au jour** : une livraison à 15 h le jour promis n'est pas un retard).
- `is_late = 0` sinon.
- Calculée uniquement pour les commandes `delivered` avec une date de livraison renseignée.
  Les autres commandes n'ont pas de cible et sont exclues de l'entraînement.

## Déséquilibre des classes

Taux de retard mesuré : **6,77 %** (96 470 commandes avec cible). Un modèle qui prédit toujours
« à l'heure » obtiendrait environ 93 % d'accuracy : on évalue donc avec précision, rappel et F1
sur la classe « retard », et on compare à cette référence simple (baseline).

## Variables exclues (fuite de données)

| Variable | Raison |
|---|---|
| `order_delivered_customer_date` | C'est la cible elle-même |
| `order_delivered_carrier_date` | Connue seulement après l'expédition |
| `order_approved_at` | Connue seulement après l'achat |
| `order_status` | Reflète l'issue de la commande |
| Avis clients (`order_reviews`) | Postérieurs à la livraison |

## Évaluation

Découpage **temporel** : entraînement sur les commandes les plus anciennes, test sur les plus
récentes. Les transformations (encodage, normalisation) sont apprises sur l'entraînement
uniquement.