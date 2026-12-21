# Schéma des événements Kafka

- **Topic** : `olist.orders` (à confirmer avec le membre B)
- **Clé du message** : `order_id`
- **Format** : JSON, un événement par message
- **Rejeu** : les événements sont publiés dans l'ordre de `event_ts`, avec un délai entre deux
  événements égal à l'écart réel divisé par `REPLAY_SPEED`.
- **Source du schéma** : `ingestion/olist_prep.py` (fonction `build_events`).

## `order_placed` (à l'achat, utilisé pour prédire)

```json
{
  "event_type": "order_placed",
  "event_ts": "2017-09-12T14:03:22",
  "order_id": "…",
  "seller_id": "…",
  "customer_state": "SP",
  "seller_state": "RJ",
  "product_category": "…",
  "n_items": 2,
  "n_sellers": 1,
  "price_total": 89.9,
  "freight_total": 18.5,
  "weight_total_g": 1200,
  "volume_total_cm3": 4500,
  "payment_type": "credit_card",
  "installments": 3,
  "distance_km": 412.7,
  "purchase_hour": 14,
  "purchase_dow": 1,
  "promised_days": 21,
  "estimated_delivery_ts": "2017-10-03T00:00:00"
}
```

## `order_delivered` (à la livraison réelle, fournit la cible)

```json
{
  "event_type": "order_delivered",
  "event_ts": "2017-09-30T10:15:00",
  "order_id": "…",
  "is_late": 0
}
```

Le streaming prédit sur `order_placed` uniquement. Le batch joint `order_placed` et
`order_delivered` (par `order_id`) dans l'historique HDFS pour construire le jeu d'entraînement.