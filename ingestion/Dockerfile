
FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt /app/requirements.txt

RUN python -m pip install --no-cache-dir -r /app/requirements.txt \
    && python -m pip install --no-cache-dir kafka-python==2.2.15

COPY ingestion/ /app/ingestion/
COPY data/ /app/data/

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092
ENV DATA_PATH=/app/data/raw
ENV REPLAY_SPEED=3600

CMD ["python", "ingestion/olist_prep.py", "--preview", "5"]
