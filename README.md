# CommercePulse AI - Plateforme Big Data d'analyse e-commerce et de prédiction des retards de livraison

## 1. Présentation du projet

Les retards de livraison ont un effet sur la satisfaction des clients et le suivi des vendeurs. Dans ce projet, nous utilisons les données e-commerce d'Olist pour analyser les commandes, les délais et les différences entre vendeurs et régions.

Nous avons mis en place un environnement Docker avec Kafka, Spark et HDFS pour gérer l'ingestion, le traitement et le stockage des données. Nous rejouons les commandes historiques sous forme d'événements pour tester une ingestion en continu.

L'objectif est de construire une chaîne de traitement distribuée et de préparer un modèle qui prédit les retards à partir des informations disponibles au moment de l'achat.

## 2. Objectifs du projet

Nous cherchons à ingérer les données historiques et les événements rejoués avec Kafka, à les stocker dans HDFS au format Parquet, puis à les traiter avec Spark. Les analyses Spark SQL doivent permettre de suivre les retards par vendeur, région, mois, catégorie de produits et distance.

La prédiction avec Spark MLlib, le stockage des résultats dans PostgreSQL et leur présentation avec Streamlit sont prévus pour la suite. Ces fonctionnalités ne sont pas encore implémentées. L'état des traitements disponibles est précisé à la fin de ce README.

## 3. Jeu de données

Nous utilisons le **Brazilian E-Commerce Public Dataset by Olist**, disponible sur Kaggle. Les CSV sont présents dans `data/raw/olist/`, aucun téléchargement supplémentaire n'est nécessaire pour les commandes présentées ici.

Les tables utilisées pour préparer les commandes sont celles des commandes, des articles, des produits, des clients, des vendeurs, des paiements et de la géolocalisation. Elles permettent de relier les dates d'achat et de livraison aux prix, aux frais de port, aux produits et aux positions des clients et des vendeurs.

Les données sources contiennent **99 441 commandes**. La préparation conserve **98 666 commandes ayant des articles**. Parmi elles, **96 470 commandes livrées avec une date de livraison** permettent de calculer la cible, avec **6 534 retards**, soit **6,77 %**.

La cible `is_late` vaut 1 si la date de livraison dépasse la date estimée, en comparant les jours. Une livraison dans la journée promise n'est donc pas considérée comme un retard. Les commandes sans cible sont exclues de l'entraînement prévu. Nous réservons les données connues après l'achat, comme la livraison réelle et les avis clients, au calcul de la cible ou à l'analyse, pour éviter les fuites de données.

Les détails sont dans le [dictionnaire de données](docs/data_dictionary.md), la [définition de la cible](docs/label_and_leakage.md) et le [résumé de l'exploration](docs/exploration_summary.md).

## 4. Architecture technique

La chaîne métier visée est la suivante. Le traitement Structured Streaming Olist reste à développer, le schéma ne représente donc pas un pipeline déjà validé de bout en bout.

```text
Données Olist
     |
     v
Producteur Python
     |
     v
Apache Kafka
     |
     v
Spark Structured Streaming — traitement Olist à finaliser
     |
     v
HDFS (Parquet)
     |
     v
Spark Batch / Spark SQL
     |
     v
Indicateurs et analyses
     |
     v
MLlib / PostgreSQL / Streamlit — étapes futures
```

Le producteur prépare deux types d'événements JSON : `order_placed` à l'achat et `order_delivered` à la livraison. La clé Kafka est `order_id`. Le second événement fournit la cible `is_late`, qui n'est pas incluse dans l'événement d'achat. Le [schéma des événements](docs/event_schema.md) décrit les champs échangés.

Kafka reçoit les événements. Spark Structured Streaming doit les lire et écrire l'archive Parquet dans HDFS. Les jobs batch peuvent ensuite joindre achats et livraisons pour calculer les indicateurs avec Spark SQL.

L'infrastructure Docker Compose comprend un NameNode, deux DataNodes et une réplication HDFS de facteur 2, ainsi qu'un Spark Master et deux Spark Workers. Kafka utilise un seul broker en mode KRaft, qui joue aussi le rôle de contrôleur, sans ZooKeeper. Les services communiquent sur le réseau Docker `bigdata`.

Les adresses sont `kafka:9092` depuis les conteneurs, `localhost:9092` depuis l'ordinateur, `hdfs://namenode:8020` pour HDFS et `spark://spark-master:7077` pour Spark. Le listener externe Kafka écoute sur `29092` dans le conteneur et est publié sur le port hôte `9092`. Les données HDFS et Kafka utilisent des volumes persistants.

Chaque worker dispose d'un cœur et de 1 Gio annoncés à Spark. Nous utilisons deux DataNodes pour tester la réplication et la lecture après une panne. Comme les conteneurs tournent sur le même ordinateur et que le NameNode est unique, cette configuration ne couvre pas la panne de l'ordinateur ou du NameNode.

## 5. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Docker Compose | Démarrage et configuration des services |
| Apache Hadoop HDFS 3.4.2 | Stockage distribué et réplication |
| Apache Kafka 3.9.1 | Ingestion des événements |
| Apache Spark 3.5.9 | Traitement distribué sur le cluster |
| Spark Structured Streaming | Lecture Kafka et archivage dans le test technique |
| Spark SQL | Calcul des indicateurs dans les jobs batch disponibles sur `origin/main` |
| Python / PySpark | Préparation, producteur et traitements Spark |
| Parquet | Stockage des données et des résultats analytiques |

L'image Spark utilise Scala 2.12 et Java 17. Le connecteur Kafka correspond à Spark 3.5.9 et Scala 2.12. L'image ingestion utilise Python 3.13 ; pandas et NumPy servent à préparer les données, et PyArrow à écrire du Parquet. MLlib, PostgreSQL et Streamlit restent prévus pour les prochaines étapes.

## 6. Organisation du projet

```text
commercepulse-team/
├── infra/
│   ├── docker-compose.yml
│   ├── hadoop/config/
│   ├── spark/config/
│   ├── jobs/test_kafka_hdfs.py
│   └── scripts/
├── ingestion/
│   ├── Dockerfile
│   ├── olist_prep.py
│   └── olist_producer.py
├── streaming/                  # Aucun job métier pour le moment
├── batch/
│   ├── jobs/test_spark_hdfs.py
│   └── notebooks/1_exploration.ipynb
├── dashboard/                  # Répertoire réservé au tableau de bord
├── data/raw/olist/
├── docs/
├── requirements.txt
└── README.md
```

`infra/` regroupe les services, les configurations et les tests techniques. `ingestion/` contient la préparation des commandes et le producteur. `streaming/` est réservé aux traitements de flux métier et `batch/` aux analyses historiques. Les fichiers sources sont dans `data/`, et les choix sur les données et les événements sont décrits dans `docs/`.

## 7. Répartition du travail et contributions

### Membre A — Imane : infrastructure et exécution du cluster

Imane a configuré Docker Compose, HDFS et Spark, puis intégré la connectivité Kafka et son stockage persistant. Elle a ajouté l'initialisation des chemins HDFS, le script commun de soumission et le chargement du connecteur Spark–Kafka. Les tests couvrent l'archivage technique Kafka → Spark → HDFS, la reprise avec checkpoint, la réplication et une panne de DataNode. L'utilisation des ressources a aussi été observée avec `docker stats`.

### Membre B — Nada : ingestion et streaming

Nada a développé le producteur Kafka, qui utilise la préparation partagée pour rejouer les commandes dans l'ordre des événements et publier des messages JSON. Le producteur est disponible et a été testé sur un lot de dix événements Olist.

### Membre C — Hafssa : données, analyse batch et qualité

Hafssa a réalisé l'exploration, la préparation des données et la construction de la cible de retard. Ces éléments sont présents dans cette branche. Les traitements Spark SQL, le contrôle qualité et le notebook de comparaison avec pandas sont disponibles dans la référence locale `origin/main` et restent à intégrer.

Les deux jobs batch ont été exécutés sur le cluster à partir d'une archive de contrôle générée directement depuis Olist. Le contrôle a validé 195 136 événements, sans doublon ni livraison sans achat correspondant, et les sept sorties analytiques ont été produites. 

## 8. Prérequis

Il faut Docker Desktop avec Docker Compose, Git et Bash pour les scripts. Le script `test-spark.sh` utilise aussi `curl` et Python 3 sur l'ordinateur. Aucun Spark ou Hadoop local n'est nécessaire : ils s'exécutent dans Docker.

Les essais ont été réalisés sur macOS Apple Silicon, avec des conteneurs ARM64. Sous Windows, utiliser Docker Desktop avec WSL2 et un terminal Bash, ou Git Bash avec les commandes nécessaires disponibles. Une validation complète sous Windows reste à faire.

Une connexion Internet est nécessaire pour récupérer les images, construire l'image ingestion et télécharger le connecteur Spark–Kafka au premier lancement. Nous n'avons pas fixé de configuration matérielle minimale validée. La mémoire annoncée aux workers ne représente pas toute la consommation de Docker, elle peut être observée avec `docker stats --no-stream`.

## 9. Installation et démarrage

Toutes les commandes suivantes sont à exécuter depuis la racine du dépôt, dans une version contenant les scripts présentés ici.

```bash
docker compose -f infra/docker-compose.yml up -d
docker compose -f infra/docker-compose.yml ps
bash infra/scripts/init-hdfs.sh
```

L'initialisation attend que HDFS quitte le safemode, puis crée les répertoires suivants :

```text
/commercepulse/archive
/commercepulse/checkpoints/orders_archive
/commercepulse/gold/indicators
/commercepulse/tests
```

Les trois premiers chemins sont préparés pour l'archive métier, sa progression et les indicateurs. Leur création ne signifie pas qu'ils contiennent déjà les résultats du pipeline Olist. Les tests techniques écrivent dans des chemins distincts sous `/commercepulse/tests`.

L'interface [Spark Master](http://localhost:18080) permet de consulter les workers, les applications et les ressources annoncées. L'interface [HDFS NameNode](http://localhost:9870) permet de consulter les DataNodes, le stockage et les fichiers HDFS. Le port `18080` expose le master, pas un Spark History Server.

Le service `python-ingestion` est associé au profil `ingestion`. Le démarrage général ne lance donc pas automatiquement un rejeu de toutes les commandes.

## 10. Validation de l'infrastructure

Exécuter les tests successivement, sans autre traitement Spark en parallèle. Lancer le test de panne DataNode en dernier.

```bash
bash infra/scripts/test-spark.sh
bash infra/scripts/test-hdfs.sh
bash infra/scripts/test-kafka.sh
bash infra/scripts/test-hdfs-failover.sh
```

`test-spark.sh` vérifie que le master est actif et que deux workers sont enregistrés. Le résultat attendu est `SPARK TEST PASSED`.

`test-hdfs.sh` vérifie les deux DataNodes, la configuration de réplication et l'écriture d'un fichier de test unique. Il attend deux répliques et contrôle les blocs avec `fsck`. Le résultat attendu est `HDFS TEST PASSED`, avec un fichier `HEALTHY` et une réplication moyenne de 2.

`test-kafka.sh` crée un topic dédié, publie et consomme deux messages, puis lance le test Spark sur le cluster. Le test écrit et relit le Parquet dans HDFS, conserve deux messages après une reprise avec le même checkpoint, puis atteint trois messages après un nouvel envoi. Il vérifie aussi l'accès Spark aux chemins applicatifs. Le résultat attendu est `KAFKA STREAMING RESTART TEST PASSED`. Il utilise l'adresse Kafka interne ; la publication et la consommation depuis l'hôte sur `localhost:9092` ont été vérifiées séparément.

### 4.1 Configuration du producteur Kafka

Le producteur (`ingestion/olist_producer.py`) rejoue les événements du dataset Olist dans le topic Kafka `olist.orders`.

**Variables de configuration :**

| Variable | Valeur | Description |
|---|---:|---|
| `KAFKA_TOPIC` | `olist.orders` | Topic Kafka cible |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Adresse Kafka depuis Docker |
| `REPLAY_SPEED` | `98159.506993` | Facteur de vitesse du rejeu |
| `MAX_DELAY_SECONDS` | `1` | Pause maximale entre deux événements |

Le facteur de vitesse a été calculé pour viser environ 10 minutes pour les 195 136 événements du dataset. La durée réelle dépend également du temps d'envoi des messages à Kafka.

**Lancer le producteur :**

```cmd
docker compose -f infra/docker-compose.yml run --rm --entrypoint python python-ingestion ingestion/olist_producer.py
```

**Options disponibles :**

- `--limit 10` : publier uniquement 10 événements (test).
- `--speed 98159.506993` : définir le facteur de vitesse.
- `--max-delay 1` : limiter chaque pause à une seconde.
- `--no-delay` : publier immédiatement, sans pause.

Exemple de test :

```cmd
docker compose -f infra/docker-compose.yml run --rm --entrypoint python python-ingestion ingestion/olist_producer.py --limit 10 --no-delay
```

### 4.2 Archivage Kafka vers HDFS avec Spark Streaming

Le job `streaming/archive_stream.py` utilise Spark Structured Streaming pour :

1. Lire les événements du topic Kafka `olist.orders`.
2. Convertir les messages JSON avec un schéma explicite.
3. Filtrer les événements invalides.
4. Écrire les événements dans HDFS au format Parquet en mode `append`.

**Chemins HDFS :**

| Élément | Chemin |
|---|---|
| Archive | `/commercepulse/archive` |
| Checkpoint | `/commercepulse/checkpoints/archive` |

**Lancer le job Spark :**

Dans un premier terminal CMD :

```cmd
docker compose -f infra/docker-compose.yml cp streaming\archive_stream.py spark-master:/tmp/archive_stream.py
```

Puis :

```cmd
docker compose -f infra/docker-compose.yml exec spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.cores.max=1 --driver-memory 512m /tmp/archive_stream.py
```

Le job utilise le master Spark configuré dans le cluster (`spark://spark-master:7077`). Le terminal doit rester ouvert pendant son exécution.

**Vérifier l'archive :**

```cmd
docker compose -f infra/docker-compose.yml exec namenode hdfs dfs -ls /commercepulse/archive
```

**Vérifier le checkpoint :**

```cmd
docker compose -f infra/docker-compose.yml exec namenode hdfs dfs -ls /commercepulse/checkpoints/archive
```

**Reprise après arrêt :**

- Arrêter le job avec `Ctrl+C`.
- Relancer la même commande `spark-submit`.
- Conserver le même chemin de checkpoint.
- Spark reprend la lecture à partir des offsets enregistrés, sans retraiter les anciens offsets déjà validés.

Ne pas supprimer le checkpoint pendant une reprise normale. Si la logique ou le schéma du job change, utiliser un nouveau checkpoint après coordination avec l'équipe.

Publier dix événements sans attendre les délais du rejeu :

```bash
docker compose -f infra/docker-compose.yml run --rm \
  python-ingestion python ingestion/olist_producer.py \
  --limit 10 --no-delay
```

`--limit 10` limite le nombre d'événements, et non le nombre de commandes. `--no-delay` supprime les attentes entre événements. `--rm` retire seulement le conteneur temporaire du producteur après son exécution ; il ne supprime pas le broker ni ses messages.

Sans `--no-delay`, l'écart entre deux événements est divisé par la vitesse de rejeu. `--speed 3600`, également la valeur par défaut de `REPLAY_SPEED`, transforme une heure historique en une seconde. La valeur `--limit 0`, par défaut, publie tous les événements.

Le topic par défaut est `olist.orders`. Pour utiliser un autre topic, ajouter par exemple `-e KAFKA_TOPIC=olist-demo` après `run --rm`. Le producteur conserve l'adresse interne `kafka:9092` dans Docker. Republier les mêmes événements ajoute de nouveaux messages Kafka.

Pour préparer les données et lancer le producteur directement sur l'ordinateur, utiliser un environnement Python compatible avec les dépendances de `requirements.txt` et installer aussi `kafka-python==2.2.15`. Les commandes Python sont :

```bash
python ingestion/olist_prep.py --preview 3
python ingestion/olist_producer.py --limit 10 --no-delay
```

La préparation écrit `data/processed/orders.parquet` et affiche les contrôles de base. Le producteur local utilise `localhost:9092` par défaut. Il ne charge pas automatiquement le fichier `.env` : les valeurs personnalisées doivent être exportées dans le terminal. Le chemin des CSV est défini par `olist_prep.py` vers `data/raw/olist/` ; la variable `DATA_PATH` ne le modifie pas actuellement.

## 12. Exécution des jobs Spark

Le script commun copie le fichier Python dans le conteneur master, puis lance `spark-submit` en mode client sur `spark://spark-master:7077`. Il transmet les arguments du job et son code de sortie, puis retire sa copie temporaire.

La syntaxe générale est la suivante ; remplacer `chemin/job.py` par un fichier existant :

```bash
bash infra/scripts/submit-job.sh chemin/job.py
```

Pour un job qui lit Kafka :

```bash
bash infra/scripts/submit-job.sh --kafka chemin/job.py
```

L'option `--kafka` charge `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9` avec `--packages`. Le script réserve 512 Mio au driver, 1 Gio et un cœur par executor, avec un maximum de deux cœurs par application. Nous lançons les traitements successivement pour ne pas bloquer un batch derrière un streaming qui occupe les deux workers.

Le test Kafka complet est directement accessible avec `bash infra/scripts/test-kafka.sh`. Le fichier `batch/jobs/test_spark_hdfs.py` est un autre test d'intégration, mais attend un fichier HDFS préalable à `/commercepulse/tests/test.txt` ; le script `test-hdfs.sh` ne prépare pas cette entrée.

Le script de soumission copie uniquement le fichier principal. Les futurs jobs qui importent d'autres modules locaux devront aussi distribuer ces modules. Les jobs d'indicateurs ne sont pas encore exécutables depuis leurs chemins habituels dans cette branche, car leurs fichiers restent à intégrer.

## 13. Gestion des modifications Git

Chaque membre travaille sur sa branche et relit les fichiers avant de les publier.

```bash
git branch --show-current
git status --short
git diff
```

Préparer seulement les fichiers concernés, en remplaçant `<fichiers-modifies>` par leurs chemins :

```bash
git add <fichiers-modifies>
git diff --cached --check
git diff --cached
```

Après relecture :

```bash
git commit -m "Description des modifications"
git push -u origin HEAD
```

Cette commande publie la branche courante sans la fusionner dans `main`. Éviter les push forcés. Si le push est refusé, vérifier les différences avec la branche distante avant de poursuivre.

## 14. Arrêt de l'infrastructure

```bash
docker compose -f infra/docker-compose.yml stop
```

Cette commande arrête les services en conservant les conteneurs et les volumes persistants. Ne pas utiliser `docker compose -f infra/docker-compose.yml down -v` si l'on souhaite conserver les données HDFS et Kafka.

## 15. État actuel et prochaines étapes

Nous avons validé le cluster Hadoop et Spark, les communications Kafka interne et externe, le connecteur Spark–Kafka, la soumission distribuée, l'archivage technique en Parquet et sa reprise avec checkpoint. La réplication HDFS et la lecture après l'arrêt d'un DataNode ont également été vérifiées. Le stockage Kafka a conservé les messages après recréation du conteneur.

La prochaine étape est de finaliser le streaming métier Olist, d'intégrer les jobs batch disponibles dans la branche commune et de valider la chaîne complète sur les événements Olist. Les tests techniques et le batch sur une archive générée directement depuis les CSV ne suffisent pas à valider cette chaîne de bout en bout. Nous poursuivrons ensuite avec la prédiction MLlib, PostgreSQL et le tableau de bord Streamlit.
