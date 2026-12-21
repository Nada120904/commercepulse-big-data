# Résumé de l'exploration - dataset Olist

- Commandes : 99 441 ; livrées : 96 478 (96 470 avec date de livraison, utilisées).
- Cible `is_late` : date de livraison client > date estimée (comparaison au jour).
- Taux de retard : 6,77 % (classes déséquilibrées).
- Aucune livraison antérieure à l'achat.
- Activité : quelques centaines de commandes fin 2016, croissance à partir de janvier 2017.
- Choix à valider : découpage temporel pour l'évaluation ; entraînement à partir de janvier 2017.
- Variables exclues (fuite de données) : approved_at, carrier_date, delivered_customer_date,
  avis client, order_status.