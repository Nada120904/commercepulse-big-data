"""Job Spark batch : indicateurs de retard de livraison (Spark SQL).

Lit l'archive d'événements dans HDFS (Parquet), joint `order_placed` et
`order_delivered` par `order_id`, puis calcule les indicateurs du cas métier
(performance des vendeurs et des régions). Résultats écrits en Parquet dans HDFS.

Contrat sur l'archive (voir docs/event_schema.md et docs/decisions.md) :
un seul jeu Parquet contenant tous les événements, avec une colonne `event_type`.

Soumission sur le cluster (depuis la racine du dépôt, cluster démarré) :
    docker compose -f infra/docker-compose.yml cp batch/jobs/batch_indicators.py spark-master:/tmp/batch_indicators.py
    docker compose -f infra/docker-compose.yml exec spark-master /opt/spark/bin/spark-submit /tmp/batch_indicators.py --input hdfs://namenode:8020/commercepulse/archive_sample
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

HDFS = "hdfs://namenode:8020"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", default=f"{HDFS}/commercepulse/archive",
                   help="dossier Parquet de l'archive d'événements")
    p.add_argument("--output", default=f"{HDFS}/commercepulse/gold/indicators",
                   help="dossier de sortie des indicateurs")
    p.add_argument("--min-orders", type=int, default=100,
                   help="nombre minimum de commandes pour classer un vendeur / une catégorie")
    return p.parse_args()


def load_labelled_orders(spark: SparkSession, path: str) -> DataFrame:
    """Commandes ayant un événement d'achat ET un événement de livraison."""
    events = (
        spark.read.parquet(path)
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        # Un rejeu Kafka peut dupliquer des événements : on garde un seul exemplaire.
        .dropDuplicates(["event_type", "order_id"])
    )

    placed = events.filter(F.col("event_type") == "order_placed").select(
        "order_id", "seller_id", "customer_state", "seller_state", "product_category",
        "n_items", "price_total", "freight_total", "distance_km", "promised_days",
        F.col("event_ts").alias("purchase_ts"),
        F.to_timestamp("estimated_delivery_ts").alias("estimated_ts"),
    )
    delivered = events.filter(F.col("event_type") == "order_delivered").select(
        "order_id",
        F.col("is_late").cast("int").alias("is_late"),
        F.col("event_ts").alias("delivered_ts"),
    )

    return (
        placed.join(delivered, "order_id", "inner")
        .withColumn("purchase_month", F.date_format("purchase_ts", "yyyy-MM"))
        .withColumn("delivery_days",
                    F.datediff(F.to_date("delivered_ts"), F.to_date("purchase_ts")))
        .withColumn("distance_band",
                    F.when(F.col("distance_km").isNull(), "inconnue")
                    .when(F.col("distance_km") < 100, "1) moins de 100 km")
                    .when(F.col("distance_km") < 500, "2) 100-500 km")
                    .when(F.col("distance_km") < 1000, "3) 500-1000 km")
                    .when(F.col("distance_km") < 2000, "4) 1000-2000 km")
                    .otherwise("5) plus de 2000 km"))
    )


def build_queries(min_orders: int) -> dict[str, str]:
    stats = ("COUNT(*) AS orders, SUM(is_late) AS late_orders, "
             "ROUND(AVG(is_late) * 100, 2) AS late_rate_pct")
    return {
        "kpi_global": (
            f"SELECT {stats}, ROUND(AVG(promised_days), 1) AS avg_promised_days, "
            "ROUND(AVG(delivery_days), 1) AS avg_delivery_days FROM orders_labelled"),
        "late_by_customer_state": (
            f"SELECT customer_state, {stats} FROM orders_labelled "
            "GROUP BY customer_state ORDER BY late_rate_pct DESC"),
        "late_by_seller_state": (
            f"SELECT seller_state, {stats} FROM orders_labelled "
            "GROUP BY seller_state ORDER BY late_rate_pct DESC"),
        "late_by_month": (
            f"SELECT purchase_month, {stats} FROM orders_labelled "
            "GROUP BY purchase_month ORDER BY purchase_month"),
        "late_by_category": (
            f"SELECT product_category, {stats} FROM orders_labelled "
            f"GROUP BY product_category HAVING COUNT(*) >= {min_orders} "
            "ORDER BY late_rate_pct DESC"),
        "late_by_distance_band": (
            f"SELECT distance_band, {stats} FROM orders_labelled "
            "GROUP BY distance_band ORDER BY distance_band"),
        "seller_ranking": (
            f"SELECT seller_id, seller_state, {stats} FROM orders_labelled "
            f"GROUP BY seller_id, seller_state HAVING COUNT(*) >= {min_orders} "
            "ORDER BY late_rate_pct DESC"),
    }


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.appName("CommercePulse-Batch-Indicators").getOrCreate()
    try:
        orders = load_labelled_orders(spark, args.input).cache()
        orders.createOrReplaceTempView("orders_labelled")
        print(f"Commandes avec cible : {orders.count():,}")

        for name, sql in build_queries(args.min_orders).items():
            print(f"\n=== {name} ===")
            result = spark.sql(sql)
            result.show(15, truncate=False)
            result.write.mode("overwrite").parquet(f"{args.output}/{name}")

        print(f"\nIndicateurs écrits dans {args.output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
