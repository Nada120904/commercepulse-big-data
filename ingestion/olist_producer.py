
"""
Producteur Kafka pour le rejeu des événements du dataset Olist.

Le script :
1. Charge et prépare les commandes Olist.
2. Transforme les commandes en événements order_placed et order_delivered.
3. Publie les événements dans le topic Kafka configuré.
4. Reproduit approximativement l'écart temporel entre les événements.

Configuration possible avec les variables d'environnement :
- KAFKA_TOPIC
- KAFKA_BOOTSTRAP_SERVERS
- REPLAY_SPEED
- MAX_DELAY_SECONDS
"""

import argparse
import json
import os
import time
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

from olist_prep import build_orders, build_events


def main():
    """Charge les événements Olist et les publie dans Kafka."""

    # Configuration des paramètres de lancement.
    parser = argparse.ArgumentParser(
        description="Replay Olist order events into Kafka."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Maximum number of events to publish; 0 means all events.",
    )

    parser.add_argument(
        "--speed",
        type=float,
        default=float(os.getenv("REPLAY_SPEED", "3600")),
        help="Replay speed: 3600 means one hour of real time becomes one second.",
    )

    parser.add_argument(
        "--max-delay",
        type=float,
        default=float(os.getenv("MAX_DELAY_SECONDS", "1")),
        help="Maximum delay between two events in seconds.",
    )

    parser.add_argument(
        "--no-delay",
        action="store_true",
        help="Publish events immediately, without replay delays.",
    )

    args = parser.parse_args()

    # Vérification des paramètres pour éviter une configuration invalide.
    if args.limit < 0:
        parser.error("--limit must be 0 or greater.")

    if args.speed <= 0:
        parser.error("--speed must be greater than 0.")

    if args.max_delay <= 0:
        parser.error("--max-delay must be greater than 0.")

    # Paramètres de connexion Kafka.
    topic = os.getenv("KAFKA_TOPIC", "olist.orders")
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )

    # Chargement et préparation des données Olist.
    print("Loading Olist data...", flush=True)

    orders = build_orders()
    events = build_events(orders)

    # Limitation du nombre d'événements pour les tests.
    if args.limit:
        events = events[:args.limit]

    if not events:
        print("No events to publish.")
        return

    print(
        f"Prepared {len(events)} events for topic '{topic}'.",
        flush=True,
    )
    print(f"Kafka broker: {bootstrap_servers}", flush=True)

    # Création du producteur Kafka.
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
    )

    published = 0
    previous_timestamp = None

    try:
        # Publication des événements dans leur ordre chronologique.
        for event in events:

            current_timestamp = datetime.fromisoformat(
                event["event_ts"]
            )

            # Calcul du délai entre deux événements.
            # Le délai réel est divisé par la vitesse de rejeu.
            if previous_timestamp is not None and not args.no_delay:

                elapsed = (
                    current_timestamp - previous_timestamp
                ).total_seconds()

                delay = min(
                    max(0, elapsed / args.speed),
                    args.max_delay,
                )

                if delay > 0:
                    time.sleep(delay)

            # Envoi de l'événement :
            # - clé Kafka : order_id
            # - valeur Kafka : événement au format JSON
            producer.send(
                topic,
                key=str(event["order_id"]),
                value=event,
            ).get(timeout=30)

            published += 1
            previous_timestamp = current_timestamp

            # Affichage périodique de la progression.
            if published == 1 or published % 100 == 0:
                print(
                    f"Published {published}/{len(events)} events "
                    f"(latest: {event['event_type']})",
                    flush=True,
                )

        # Attendre la confirmation de tous les envois en attente.
        producer.flush()

        print(
            f"Finished: {published} events published.",
            flush=True,
        )

    except (KafkaError, OSError, ValueError) as exc:
        print(f"Publishing failed: {exc}", flush=True)
        raise

    finally:
        # Libérer les ressources même en cas d'erreur.
        producer.close()


if __name__ == "__main__":
    main()
