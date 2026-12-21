"""Entraînement du modèle de prédiction des retards de livraison (Spark ML).

Étapes :
  1. Lit l'archive d'événements (Parquet) et joint `order_placed` + `order_delivered`.
  2. Découpe PAR DATE : entraînement < validation < test (jamais de découpage aléatoire).
  3. Compare 3 techniques (régression logistique, forêt aléatoire, GBT) sur la validation.
  4. Règle la meilleure technique (petite grille de paramètres), choisit le seuil de décision.
  5. Réentraîne, évalue UNE SEULE FOIS sur le test, compare à des références simples.
  6. Sauvegarde le PipelineModel (préparations incluses) + metrics.json + prédictions de test
     dans HDFS, versionnés (v1, v2, ...), puis vérifie que le modèle rechargé prédit
     sur des événements SANS cible (comme le fera le job streaming).

Soumission (cluster démarré, archive dans HDFS) :
    docker compose -f infra/docker-compose.yml cp batch/jobs/train_model.py spark-master:/tmp/train_model.py
    docker compose -f infra/docker-compose.yml exec spark-master /opt/spark/bin/spark-submit /tmp/train_model.py --input hdfs://namenode:8020/commercepulse/archive_sample --version v1
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    SQLTransformer,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

HDFS = "hdfs://namenode:8020"

# Variables explicatives : toutes connues à l'achat (voir docs/label_and_leakage.md).
CATEGORICAL = ["customer_state", "seller_state", "product_category", "payment_type"]
LOG_NUMERIC = ["price_total", "freight_total", "weight_total_g", "volume_total_cm3"]
PLAIN_NUMERIC = [
    "n_items", "n_sellers", "installments", "distance_km",
    "purchase_hour", "purchase_dow", "promised_days",
]
DERIVED = ["freight_ratio", "same_state", "is_weekend"]
NUMERIC_FEATURES = [f"{c}__n" for c in LOG_NUMERIC + PLAIN_NUMERIC + DERIVED]
# seller_id (3 000 valeurs) et order_id ne sont PAS des variables du modèle.
EXCLUDED = ["order_id", "seller_id"]

THRESHOLDS = [round(0.05 * i, 2) for i in range(1, 20)]

GRIDS = {
    "logistic_regression": [
        {"regParam": r, "elasticNetParam": e} for r in (0.0, 0.01, 0.1) for e in (0.0, 0.5)
    ],
    "random_forest": [{"numTrees": n, "maxDepth": d} for n in (50, 100) for d in (6, 10)],
    "gbt": [{"maxIter": i, "maxDepth": d} for i in (30, 60) for d in (4, 6)],
}


# --------------------------------------------------------------------------- arguments
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", default=f"{HDFS}/commercepulse/archive")
    p.add_argument("--models-dir", default=f"{HDFS}/commercepulse/models/late_delivery")
    p.add_argument("--version", default="v1")
    p.add_argument("--train-from", default="2017-01-01", help="début des données (2016 est quasi vide)")
    p.add_argument("--valid-from", default="2018-02-01", help="début de la validation")
    p.add_argument("--test-from", default="2018-05-01", help="début du test")
    p.add_argument("--test-until", default=None, help="fin du test (exclue), ex. 2018-08-01")
    p.add_argument("--baseline-distance", type=float, default=1000.0)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--no-refit", action="store_true", help="ne pas réentraîner sur train+validation")
    p.add_argument("--quick", action="store_true", help="grilles et arbres réduits (tests)")
    p.add_argument("--grid-size", type=int, default=None, help="nombre maximal de configurations de tuning")
    args = p.parse_args()
    if args.grid_size is not None and args.grid_size < 1:
        p.error("--grid-size doit être >= 1")
    return args


# --------------------------------------------------------------------------- données
def load_dataset(spark: SparkSession, path: str) -> DataFrame:
    """Commandes avec achat ET livraison : variables connues à l'achat + cible `label`."""
    events = (
        spark.read.parquet(path)
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .dropDuplicates(["event_type", "order_id"])
    )
    placed = events.filter(F.col("event_type") == "order_placed").select(
        "order_id", "seller_id", *CATEGORICAL,
        "n_items", "n_sellers", "price_total", "freight_total", "weight_total_g",
        "volume_total_cm3", "installments", "distance_km", "purchase_hour",
        "purchase_dow", "promised_days",
        F.col("event_ts").alias("purchase_ts"),
    )
    delivered = events.filter(F.col("event_type") == "order_delivered").select(
        "order_id", F.col("is_late").cast("double").alias("label")
    )
    return placed.join(delivered, "order_id", "inner")


def ts(value: str):
    return F.to_timestamp(F.lit(value))


def split_by_time(data: DataFrame, args: argparse.Namespace):
    base = data.filter(F.col("purchase_ts") >= ts(args.train_from))
    train = base.filter(F.col("purchase_ts") < ts(args.valid_from))
    valid = base.filter((F.col("purchase_ts") >= ts(args.valid_from)) & (F.col("purchase_ts") < ts(args.test_from)))
    test = base.filter(F.col("purchase_ts") >= ts(args.test_from))
    if args.test_until:
        test = test.filter(F.col("purchase_ts") < ts(args.test_until))
    return train, valid, test


def with_weights(df: DataFrame, pos_w: float, neg_w: float) -> DataFrame:
    return df.withColumn("weight", F.when(F.col("label") == 1.0, pos_w).otherwise(neg_w))


def class_weights(df: DataFrame) -> tuple[float, float]:
    n, pos = df.agg(F.count("*"), F.sum("label")).first()
    pos = pos or 0
    neg = n - pos
    if not pos or not neg:
        raise ValueError("Le jeu d’entraînement doit contenir les deux classes (retard et à l’heure).")
    return n / (2.0 * pos), n / (2.0 * neg)


def describe(name: str, df: DataFrame) -> dict:
    n, late, start, end = df.agg(
        F.count("*"), F.sum("label"), F.min("purchase_ts"), F.max("purchase_ts")
    ).first()
    info = {"rows": n, "late": int(late or 0), "late_rate": round((late or 0) / n, 4) if n else None,
            "from": str(start), "to": str(end)}
    rate = f"{info['late_rate']:.2%}" if n else "N/A"
    print(f"  {name:<11} {n:>7,} commandes | retards {rate} | {start} -> {end}")
    return info


# --------------------------------------------------------------------------- pipeline
def preprocessing_sql() -> str:
    cols = ["*"]
    cols += [f"LOG1P(CAST({c} AS DOUBLE)) AS {c}__n" for c in LOG_NUMERIC]
    cols += [f"CAST({c} AS DOUBLE) AS {c}__n" for c in PLAIN_NUMERIC]
    cols += [
        "CAST(freight_total AS DOUBLE) / NULLIF(CAST(price_total AS DOUBLE), 0) AS freight_ratio__n",
        "CASE WHEN customer_state = seller_state THEN 1.0 ELSE 0.0 END AS same_state__n",
        "CASE WHEN CAST(purchase_dow AS DOUBLE) IN (5.0, 6.0) THEN 1.0 ELSE 0.0 END AS is_weekend__n",
    ]
    return "SELECT " + ", ".join(cols) + " FROM __THIS__"


def make_classifier(name: str, seed: int, quick: bool, **params):
    common = {"featuresCol": "features", "labelCol": "label", "weightCol": "weight"}
    if name == "logistic_regression":
        defaults = {"maxIter": 100, "regParam": 0.01, "elasticNetParam": 0.0, "standardization": False}
        defaults.update(params)
        return LogisticRegression(**common, **defaults)
    if name == "random_forest":
        defaults = {"numTrees": 20 if quick else 60, "maxDepth": 8, "seed": seed}
        defaults.update(params)
        return RandomForestClassifier(**common, **defaults)
    if name == "gbt":
        defaults = {"maxIter": 10 if quick else 40, "maxDepth": 5, "stepSize": 0.1, "seed": seed}
        defaults.update(params)
        return GBTClassifier(**common, **defaults)
    raise ValueError(name)


def build_pipeline(classifier) -> Pipeline:
    """Toutes les préparations sont DANS le pipeline : le streaming n'a rien d'autre à faire."""
    imputed = [f"{c}_imp" for c in NUMERIC_FEATURES]
    idx = [f"{c}_idx" for c in CATEGORICAL]
    ohe = [f"{c}_ohe" for c in CATEGORICAL]
    return Pipeline(stages=[
        SQLTransformer(statement=preprocessing_sql()),
        Imputer(inputCols=NUMERIC_FEATURES, outputCols=imputed, strategy="median"),
        StringIndexer(inputCols=CATEGORICAL, outputCols=idx, handleInvalid="keep"),
        OneHotEncoder(inputCols=idx, outputCols=ohe, handleInvalid="keep"),
        VectorAssembler(inputCols=imputed + ohe, outputCol="features_raw", handleInvalid="keep"),
        StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True),
        classifier,
    ])


# --------------------------------------------------------------------------- métriques
def score(model: PipelineModel, df: DataFrame) -> DataFrame:
    return model.transform(df).withColumn("p1", vector_to_array("probability")[1])


def auc_scores(scored: DataFrame) -> dict:
    ev = BinaryClassificationEvaluator(rawPredictionCol="p1", labelCol="label")
    return {
        "auc_roc": round(ev.setMetricName("areaUnderROC").evaluate(scored), 4),
        "auc_pr": round(ev.setMetricName("areaUnderPR").evaluate(scored), 4),
    }


def metrics_from_counts(tp: int, fp: int, fn: int, tn: int) -> dict:
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    total = tp + fp + fn + tn
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": round(precision, 4), "recall": round(recall, 4),
            "f1": round(f1, 4), "accuracy": round((tp + tn) / total, 4) if total else 0.0}


def threshold_table(scored: DataFrame) -> dict[float, dict]:
    """Matrice de confusion et métriques de la classe « retard » pour chaque seuil (1 seul passage)."""
    exprs = [F.sum((F.col("label") == 1).cast("int")).alias("pos"),
             F.sum((F.col("label") == 0).cast("int")).alias("neg")]
    for i, t in enumerate(THRESHOLDS):
        pred = F.col("p1") >= F.lit(t)
        exprs.append(F.sum((pred & (F.col("label") == 1)).cast("int")).alias(f"tp_{i}"))
        exprs.append(F.sum((pred & (F.col("label") == 0)).cast("int")).alias(f"fp_{i}"))
    row = scored.agg(*exprs).first()
    pos, neg = row["pos"], row["neg"]
    return {t: metrics_from_counts(row[f"tp_{i}"], row[f"fp_{i}"], pos - row[f"tp_{i}"], neg - row[f"fp_{i}"])
            for i, t in enumerate(THRESHOLDS)}


def best_threshold(table: dict[float, dict]) -> float:
    return max(table, key=lambda t: (table[t]["f1"], table[t]["recall"]))


def baselines(test: DataFrame, distance_rule: float) -> dict:
    pos, neg = test.agg(F.sum((F.col("label") == 1).cast("int")), F.sum((F.col("label") == 0).cast("int"))).first()
    rule = F.col("distance_km") >= distance_rule
    tp, fp = test.agg(
        F.sum((rule & (F.col("label") == 1)).cast("int")), F.sum((rule & (F.col("label") == 0)).cast("int"))
    ).first()
    tp, fp = tp or 0, fp or 0
    return {
        "toujours_a_l_heure": metrics_from_counts(0, 0, pos, neg),
        f"regle_distance_>={int(distance_rule)}km": metrics_from_counts(tp, fp, pos - tp, neg - fp),
    }


def print_metrics(title: str, m: dict) -> None:
    print(f"  {title:<34} precision {m['precision']:.3f} | rappel {m['recall']:.3f} | "
          f"F1 {m['f1']:.3f} | accuracy {m['accuracy']:.3f} | TP {m['tp']} FP {m['fp']} FN {m['fn']} TN {m['tn']}")


# --------------------------------------------------------------------------- interprétation
def feature_names(df: DataFrame, column: str) -> list[str]:
    try:
        attrs = df.schema[column].metadata["ml_attr"]["attrs"]
        names = {a["idx"]: a["name"] for group in attrs.values() for a in group}
        return [names.get(i, f"f{i}") for i in range(max(names) + 1)]
    except Exception:
        return []


def top_features(model: PipelineModel, sample: DataFrame, k: int = 15) -> list[dict]:
    prefix = PipelineModel(model.stages[:-1])
    names = feature_names(prefix.transform(sample.limit(50)), "features_raw")
    clf = model.stages[-1]
    if hasattr(clf, "featureImportances"):
        values = list(clf.featureImportances.toArray())
    else:
        values = [abs(v) for v in clf.coefficients.toArray()]
    ranked = sorted(enumerate(values), key=lambda x: -x[1])[:k]
    def clean(name: str) -> str:
        return name.replace("__n_imp", "").replace("_ohe_", "=")

    return [{"feature": clean(names[i]) if i < len(names) else f"f{i}", "importance": round(float(v), 4)}
            for i, v in ranked]


# --------------------------------------------------------------------------- principal
def main() -> None:
    args = parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    spark = SparkSession.builder.appName("CommercePulse-Train-Model").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    base = f"{args.models_dir.rstrip('/')}/{args.version}"
    try:
        print("\n=== 1. Données et découpage temporel ===")
        data = load_dataset(spark, args.input)
        train, valid, test = split_by_time(data, args)
        train, valid, test = train.cache(), valid.cache(), test.cache()
        counts = {"train": describe("entrainement", train), "validation": describe("validation", valid),
                  "test": describe("test", test)}
        for name, df in (("entrainement", train), ("validation", valid), ("test", test)):
            info = counts[{"entrainement": "train", "validation": "validation", "test": "test"}[name]]
            if info["rows"] == 0:
                raise SystemExit(f"Jeu {name} vide : vérifiez --train-from / --valid-from / --test-from")
            if info["late"] in (0, info["rows"]):
                raise SystemExit(f"Jeu {name} : les deux classes sont nécessaires pour les métriques.")

        pos_w, neg_w = class_weights(train)
        train_w = with_weights(train, pos_w, neg_w)
        print(f"  poids de classes (entrainement) : retard x{pos_w:.2f}, a l'heure x{neg_w:.2f}")

        print("\n=== 2. Comparaison de 3 techniques (validation) ===")
        comparison = []
        for name in GRIDS:
            start = time.time()
            model = build_pipeline(make_classifier(name, args.seed, args.quick)).fit(train_w)
            scored = score(model, valid)
            result = {"technique": name, **auc_scores(scored), "seconds": round(time.time() - start)}
            tab = threshold_table(scored)
            result["best_f1"] = tab[best_threshold(tab)]["f1"]
            comparison.append(result)
            print(f"  {name:<20} AUC-PR {result['auc_pr']:.4f} | AUC-ROC {result['auc_roc']:.4f} "
                  f"| meilleur F1 {result['best_f1']:.3f} | {result['seconds']} s")
        chosen = max(comparison, key=lambda r: r["auc_pr"])["technique"]
        print(f"  -> technique retenue (AUC-PR) : {chosen}")

        print(f"\n=== 3. Tuning de {chosen} (validation) ===")
        grid = GRIDS[chosen][:2] if args.quick else GRIDS[chosen]
        if args.grid_size is not None:
            grid = grid[:args.grid_size]
        print(f"  {len(grid)} configuration(s) à tester", flush=True)
        tuning = []
        best_model = None
        best = None
        for params in grid:
            start = time.time()
            model = build_pipeline(make_classifier(chosen, args.seed, args.quick, **params)).fit(train_w)
            scored = score(model, valid)
            result = {"params": params, **auc_scores(scored), "seconds": round(time.time() - start)}
            tuning.append(result)
            if best is None or result["auc_pr"] > best["auc_pr"]:
                best, best_model = result, model
            print(f"  {json.dumps(params):<45} AUC-PR {result['auc_pr']:.4f} | AUC-ROC {result['auc_roc']:.4f} | {result['seconds']} s")
        assert best is not None and best_model is not None
        print(f"  -> meilleurs parametres : {best['params']}")

        print("\n=== 4. Seuil de décision (validation) ===")
        model = best_model  # réutiliser le modèle déjà entraîné pendant le tuning
        valid_scored = score(model, valid)
        valid_table = threshold_table(valid_scored)
        threshold = best_threshold(valid_table)
        print(f"  seuil maximisant le F1 de la classe retard : {threshold}")
        print_metrics("validation @ seuil", valid_table[threshold])

        print("\n=== 5. Modèle final et évaluation sur le TEST ===")
        if args.no_refit:
            final_model = model
        else:
            full = train.unionByName(valid)
            pos_f, neg_f = class_weights(full)
            final_model = build_pipeline(make_classifier(chosen, args.seed, args.quick, **best["params"])).fit(
                with_weights(full, pos_f, neg_f))
            print("  réentraîné sur entrainement + validation")
        test_scored = score(final_model, test).cache()
        test_auc = auc_scores(test_scored)
        test_table = threshold_table(test_scored)
        print(f"  AUC-PR {test_auc['auc_pr']:.4f} | AUC-ROC {test_auc['auc_roc']:.4f}")
        print_metrics(f"modele @ seuil {threshold}", test_table[threshold])
        refs = baselines(test, args.baseline_distance)
        for ref_name, m in refs.items():
            print_metrics(f"reference : {ref_name}", m)
        late_rate_test = counts["test"]["late_rate"]
        print(f"  (reference AUC-PR d'un tirage aleatoire = taux de retard test = {late_rate_test:.4f})")
        importances = top_features(final_model, train)
        print("  variables les plus importantes :")
        for item in importances[:10]:
            print(f"    {item['feature']:<40} {item['importance']}")

        print("\n=== 6. Sauvegarde ===")
        final_model.write().overwrite().save(f"{base}/model")
        (test_scored.select("order_id", "label", "p1", (F.col("p1") >= threshold).cast("int").alias("prediction"),
                            "customer_state", "seller_state", "product_category", "distance_km",
                            "promised_days", "purchase_ts")
         .write.mode("overwrite").parquet(f"{base}/test_predictions"))
        report = {
            "version": args.version, "created_at": datetime.now(timezone.utc).isoformat(),
            "spark_version": spark.version, "technique": chosen, "params": best["params"],
            "threshold": threshold, "refit_on_train_and_validation": not args.no_refit,
            "split": {"train_from": args.train_from, "valid_from": args.valid_from,
                      "test_from": args.test_from, "test_until": args.test_until},
            "counts": counts, "class_weights": {"late": round(pos_w, 3), "on_time": round(neg_w, 3)},
            "features": {"numeric": NUMERIC_FEATURES, "categorical": CATEGORICAL, "excluded": EXCLUDED},
            "comparison": comparison, "tuning": tuning,
            "validation": valid_table[threshold],
            "test": {**test_auc, **test_table[threshold]},
            "test_by_threshold": {str(t): m for t, m in test_table.items()},
            "baselines": refs, "top_features": importances,
            "input_columns": ["order_id", "seller_id", *CATEGORICAL, "n_items", "n_sellers", "price_total",
                              "freight_total", "weight_total_g", "volume_total_cm3", "installments",
                              "distance_km", "purchase_hour", "purchase_dow", "promised_days"],
        }
        (spark.createDataFrame([(json.dumps(report, indent=2, ensure_ascii=False),)], ["value"])
         .coalesce(1).write.mode("overwrite").text(f"{base}/metrics_json"))
        print(f"  modèle       : {base}/model")
        print(f"  métriques    : {base}/metrics_json")
        print(f"  prédictions  : {base}/test_predictions")

        print("\n=== 7. Vérification d'inférence (comme le job streaming) ===")
        loaded = PipelineModel.load(f"{base}/model")
        features_only = test.drop("label", "weight").limit(200)
        out = loaded.transform(features_only).withColumn("p1", vector_to_array("probability")[1])
        n = out.count()
        assert n == features_only.count() and out.filter(F.col("p1").isNull()).count() == 0
        print(f"  modèle rechargé : {n} événements SANS cible ont une probabilité -> INFERENCE OK")
        print(f"\nTerminé en {round(time.time() - t0)} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
