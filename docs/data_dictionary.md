# Dictionnaire de données

## Source

- **Dataset** : Brazilian E-Commerce Public Dataset by Olist (Kaggle), commandes réelles anonymisées.
- **Licence** : celle indiquée sur la page Kaggle du dataset (à vérifier et à citer dans le rapport).
- **Volume** : 99 441 commandes (2016-2018), dont 96 470 avec cible exploitable.
- **Identifiant** : `order_id`. **Horodatage** : `event_ts` (date d'achat ou de livraison selon l'événement).

## Variables explicatives (toutes connues à l'achat)

| Variable | Description | Origine |
|---|---|---|
| `seller_id` | Vendeur (premier vendeur de la commande) | order_items |
| `customer_state`, `seller_state` | États du client et du vendeur | customers, sellers |
| `product_category` | Catégorie du premier produit | products |
| `n_items`, `n_sellers` | Nombre d'articles et de vendeurs | order_items |
| `price_total`, `freight_total` | Prix total et frais de port | order_items |
| `weight_total_g`, `volume_total_cm3` | Poids et volume cumulés | products |
| `payment_type`, `installments` | Type de paiement, nombre d'échéances | order_payments |
| `distance_km` | Distance vendeur-client (centres des codes postaux) | geolocation |
| `purchase_hour`, `purchase_dow` | Heure et jour de la semaine d'achat | orders |
| `promised_days` | Délai promis (date estimée − date d'achat), en jours | orders |

## Cible

`is_late` (0 ou 1) : voir `label_and_leakage.md`.

## Qualité des données

- Aucune livraison antérieure à l'achat.
- Quelques commandes sans paiement ou sans coordonnées géographiques : valeurs manquantes à traiter
  dans la préparation ML.
- Activité quasi nulle fin 2016, croissance régulière à partir de janvier 2017.
- Valeurs manquantes parmi les variables explicatives : `product_category` (1 389),
  `distance_km` (491), `payment_type` et `installments` (1 chacune) : à traiter dans la
  préparation ML.
- 775 commandes sans article sont exclues (98 666 commandes conservées).