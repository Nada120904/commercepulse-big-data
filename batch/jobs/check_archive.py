"""Contrôle qualité de l'archive d'événements dans HDFS.

Vérifie : nombre d'événements par type, doublons, commandes sans achat ou sans
livraison, valeurs manquantes sur les colonnes clés, taux de retard.

Soumission (cluster démarré), voir l'en-tête de batch_indicators.py, avec ce fichier :
    docker compose -f infra/docker-compose.yml cp batch/jobs/check_archive.py spark-master:/tmp/check_archive.py
    docker compose -f infra/docker-compose.yml exec spark-master /opt/spark/bin/spark-submit /tmp/check_archive.py --input hdfs://namenode:8020/commercepulse/archive_sample
Option : --expected-placed 98666 --expected-delivered 96470 (valeurs du dataset complet).
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS = "hdfs://namenode:8020"
KEY_COLUMNS = ["event_type", "event_ts", "order_id"]
PLACED_COLUMNS = ["seller_id", "customer_state", "seller_state", "price_total", "promised_days"]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", default=f"{HDFS}/commercepulse/archive")
    p.add_argument("--expected-placed", type=int, default=None)
    p.add_argument("--expected-delivered", type=int, default=None)
    args = p.parse_args()

    spark = SparkSession.builder.appName("CommercePulse-Check-Archive").getOrCreate()
    problems: list[str] = []
    try:
        events = spark.read.parquet(args.input)
        total = events.count()
        print(f"Événements au total : {total:,}")

        print("\nÉvénements par type :")
        events.groupBy("event_type").count().orderBy("event_type").show(truncate=False)

        distinct = events.dropDuplicates(["event_type", "order_id"]).count()
        duplicates = total - distinct
        print(f"Doublons (même type et même order_id) : {duplicates:,}")
        if duplicates:
            problems.append(f"{duplicates} doublons (rejeu ou reprise du job ?)")

        clean = events.dropDuplicates(["event_type", "order_id"])
        placed = clean.filter(F.col("event_type") == "order_placed")
        delivered = clean.filter(F.col("event_type") == "order_delivered")
        n_placed, n_delivered = placed.count(), delivered.count()

        orphans = delivered.join(placed.select("order_id"), "order_id", "left_anti").count()
        print(f"Livraisons sans achat correspondant : {orphans:,}")
        if orphans:
            problems.append(f"{orphans} événements order_delivered sans order_placed")

        for column in KEY_COLUMNS:
            nulls = events.filter(F.col(column).isNull()).count()
            if nulls:
                problems.append(f"{nulls} valeurs nulles dans {column}")
        for column in PLACED_COLUMNS:
            nulls = placed.filter(F.col(column).isNull()).count()
            if nulls:
                print(f"Valeurs nulles dans {column} (order_placed) : {nulls:,}")
                problems.append(f"{nulls} valeurs nulles dans {column}")

        labelled = delivered.agg(F.count("*").alias("n"), F.avg("is_late").alias("rate")).first()
        if labelled["n"]:
            print(f"Taux de retard sur les livraisons : {labelled['rate']:.2%}")

        if args.expected_placed is not None and n_placed != args.expected_placed:
            problems.append(f"order_placed : {n_placed} au lieu de {args.expected_placed}")
        if args.expected_delivered is not None and n_delivered != args.expected_delivered:
            problems.append(f"order_delivered : {n_delivered} au lieu de {args.expected_delivered}")
    finally:
        spark.stop()

    if problems:
        print("\nCONTROLE : PROBLEMES DETECTES")
        for problem in problems:
            print(f" - {problem}")
        return 1
    print("\nCONTROLE QUALITE REUSSI")
    return 0


if __name__ == "__main__":
    sys.exit(main())
