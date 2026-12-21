### Résultats v1
- Modèle : logistic_regression ; seuil : 0.6.
- 441 retards détectés sur 1115, 674 retards manqués et 5348 fausses alertes.
- Précision : 7.62% ; rappel : 39.55% ; F1 : 0.1278.
- AUC-PR Spark : 0.0840 ; prévalence du test : 0.0440.
- États clients à fort taux FN : SP (89.5%, 541 retards), PR (84.6%, 39 retards), MG (80.0%, 90 retards).
- Catégories à fort taux FN : perfumaria (72.2%, 36 retards), informatica_acessorios (68.6%, 51 retards), brinquedos (67.7%, 31 retards).

### Limites et recommandations
Le nombre de fausses alertes doit être confronté au coût métier des retards non détectés. Les variations temporelles, le déséquilibre et les variables connues uniquement à l’achat limitent la généralisation. Le seuil a été choisi avant le réentraînement final : une fenêtre de calibration indépendante serait préférable. Pour une future version, utiliser des validations temporelles et un nouveau test indépendant, sans optimiser sur les résultats actuels.
