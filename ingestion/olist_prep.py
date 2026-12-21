from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "olist"
OUT = ROOT / "data" / "processed"

# Variables explicatives : toutes connues à l'achat.
PLACED_COLUMNS = [
    "order_id",
    "seller_id",
    "customer_state",
    "seller_state",
    "product_category",
    "n_items",
    "n_sellers",
    "price_total",
    "freight_total",
    "weight_total_g",
    "volume_total_cm3",
    "payment_type",
    "installments",
    "distance_km",
    "purchase_hour",
    "purchase_dow",
    "promised_days",
]

TS_FORMAT = "%Y-%m-%dT%H:%M:%S"


def _read(raw: Path, name: str, **kwargs) -> pd.DataFrame:
    return pd.read_csv(raw / f"olist_{name}_dataset.csv", **kwargs)


def haversine_km(lat1, lng1, lat2, lng2):
    """Distance à vol d'oiseau en km entre deux points (degrés)."""
    lat1, lng1, lat2, lng2 = map(np.radians, (lat1, lng1, lat2, lng2))
    a = (
        np.sin((lat2 - lat1) / 2) ** 2
        + np.cos(lat1) * np.cos(lat2) * np.sin((lng2 - lng1) / 2) ** 2
    )
    return 6371 * 2 * np.arcsin(np.sqrt(a))


def build_orders(raw: Path = RAW) -> pd.DataFrame:
    """Une ligne par commande, avec variables explicatives et cible `is_late`.

    `is_late` vaut 1 (retard), 0 (à l'heure) ou NaN (commande non livrée : pas
    de cible). Les NaN sont à exclure de l'entraînement.
    """
    orders = _read(
        raw,
        "orders",
        parse_dates=[
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    )
    items = _read(raw, "order_items")
    products = _read(raw, "products")
    customers = _read(raw, "customers")
    sellers = _read(raw, "sellers")
    pay = _read(raw, "order_payments")
    geo = (
        _read(raw, "geolocation")
        .groupby("geolocation_zip_code_prefix")[["geolocation_lat", "geolocation_lng"]]
        .mean()
    )

    # Volume du produit, puis agrégation par commande (une commande a N articles).
    products["volume_cm3"] = (
        products["product_length_cm"]
        * products["product_height_cm"]
        * products["product_width_cm"]
    )
    it = items.merge(
        products[
            [
                "product_id",
                "product_category_name",
                "product_weight_g",
                "volume_cm3",
            ]
        ],
        on="product_id",
        how="left",
    )
    it_agg = (
        it.groupby("order_id")
        .agg(
            n_items=("order_item_id", "count"),
            n_sellers=("seller_id", "nunique"),
            price_total=("price", "sum"),
            freight_total=("freight_value", "sum"),
            weight_total_g=("product_weight_g", "sum"),
            volume_total_cm3=("volume_cm3", "sum"),
            seller_id=("seller_id", "first"),
            product_category=("product_category_name", "first"),
        )
        .reset_index()
    )

    # Paiement : une commande peut avoir plusieurs lignes de paiement.
    pay_agg = (
        pay.groupby("order_id")
        .agg(
            payment_type=("payment_type", "first"),
            installments=("payment_installments", "max"),
        )
        .reset_index()
    )

    df = (
        orders.merge(it_agg, on="order_id", how="inner")
        .merge(pay_agg, on="order_id", how="left")
        .merge(
            customers[["customer_id", "customer_zip_code_prefix", "customer_state"]],
            on="customer_id",
            how="left",
        )
        .merge(
            sellers[["seller_id", "seller_zip_code_prefix", "seller_state"]],
            on="seller_id",
            how="left",
        )
    )

    # Distance vendeur-client à partir du centre de chaque code postal.
    cust_geo = geo.rename(columns=lambda c: "c_" + c)
    sell_geo = geo.rename(columns=lambda c: "s_" + c)
    df = df.merge(
        cust_geo, left_on="customer_zip_code_prefix", right_index=True, how="left"
    ).merge(sell_geo, left_on="seller_zip_code_prefix", right_index=True, how="left")
    df["distance_km"] = haversine_km(
        df["c_geolocation_lat"],
        df["c_geolocation_lng"],
        df["s_geolocation_lat"],
        df["s_geolocation_lng"],
    )

    # Variables temporelles et délai promis : connus à l'achat.
    purchase = df["order_purchase_timestamp"]
    df["purchase_hour"] = purchase.dt.hour
    df["purchase_dow"] = purchase.dt.day_of_week
    df["promised_days"] = (df["order_estimated_delivery_date"] - purchase).dt.days

    # Cible : uniquement pour les commandes livrées avec une date de livraison.
    has_label = (df["order_status"] == "delivered") & df[
        "order_delivered_customer_date"
    ].notna()
    late = (
        df["order_delivered_customer_date"].dt.normalize()
        > df["order_estimated_delivery_date"].dt.normalize()
    ).astype(float)
    df["is_late"] = late.where(has_label, np.nan)

    drop_cols = [c for c in df.columns if c.startswith(("c_geo", "s_geo"))]
    return df.drop(columns=drop_cols + ["customer_zip_code_prefix", "seller_zip_code_prefix"])


def _records(frame: pd.DataFrame) -> list[dict]:
    """DataFrame -> liste de dicts Python natifs (NaN/NaT -> None)."""
    frame = frame.astype(object).where(frame.notna(), None)
    return frame.to_dict("records")


def build_events(df: pd.DataFrame) -> list[dict]:
    """Événements à rejouer dans Kafka, triés par date réelle.

    - `order_placed`    : à la date d'achat, avec les variables explicatives
                          (jamais la cible : ce serait une fuite de données).
    - `order_delivered` : à la date de livraison réelle, avec la cible `is_late`.
    """
    placed = df[PLACED_COLUMNS].copy()
    placed["event_type"] = "order_placed"
    placed["event_ts"] = df["order_purchase_timestamp"].dt.strftime(TS_FORMAT)
    placed["estimated_delivery_ts"] = df["order_estimated_delivery_date"].dt.strftime(
        TS_FORMAT
    )

    has_label = df["is_late"].notna()
    delivered = df.loc[has_label, ["order_id"]].copy()
    delivered["is_late"] = df.loc[has_label, "is_late"].astype(int)
    delivered["event_type"] = "order_delivered"
    delivered["event_ts"] = df.loc[has_label, "order_delivered_customer_date"].dt.strftime(
        TS_FORMAT
    )

    events = _records(placed) + _records(delivered)
    events.sort(key=lambda e: (e["event_ts"], e["event_type"]))
    return events


def check(df: pd.DataFrame) -> None:
    """Vérifications de base à relancer après toute modification."""
    assert df["order_id"].is_unique, "Doublons : une jointure a dupliqué des commandes"
    labelled = df["is_late"].notna()
    print(f"Commandes : {len(df):,}")
    print(f"Avec cible : {labelled.sum():,}")
    print(f"Taux de retard : {df.loc[labelled, 'is_late'].mean():.2%}")
    missing = df[PLACED_COLUMNS].isna().sum()
    missing = missing[missing > 0]
    print("Valeurs manquantes (variables explicatives) :")
    print(missing.to_string() if len(missing) else "  aucune")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW, help="dossier des CSV Olist")
    parser.add_argument("--preview", type=int, default=0, help="affiche N événements")
    args = parser.parse_args()

    df = build_orders(args.raw)
    check(df)
    OUT.mkdir(parents=True, exist_ok=True)
    df.to_parquet(OUT / "orders.parquet", index=False)
    print(f"Écrit : {OUT / 'orders.parquet'}")

    if args.preview:
        for event in build_events(df)[: args.preview]:
            print(json.dumps(event, ensure_ascii=False))


if __name__ == "__main__":
    main()
