"""Génère un faux historique d'événements (Parquet) pour développer sans attendre B.

Il reproduit ce que le producteur Kafka publiera (même fonction build_events), mais en
une seule fois : data/processed/events_sample.parquet.

Usage (depuis la racine du dépôt, .venv activé) :
    python ingestion/make_sample_archive.py
"""
import pandas as pd

from olist_prep import OUT, build_events, build_orders

OUT.mkdir(parents=True, exist_ok=True)
events = pd.DataFrame(build_events(build_orders()))
target = OUT / "events_sample.parquet"
events.to_parquet(target, index=False)
print(f"{len(events):,} événements écrits dans {target}")
print(events["event_type"].value_counts().to_string())
