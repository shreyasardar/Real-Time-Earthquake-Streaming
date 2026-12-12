
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.dummy import DummyRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.neighbors import BallTree

DATA_PATH = Path("data/historical/earthquakes_2022_2028_context.parquet")
OUTPUT_DIR = Path("data/benchmarks")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

EARTH_RADIUS_KM = 6371.0088
LOOKAHEAD_DAYS = 7
MAX_DISTANCE_KM = 100
RADIUS_RAD = MAX_DISTANCE_KM / EARTH_RADIUS_KM

print("Loading historical earthquake catalogue...")
df = pd.read_parquet(DATA_PATH)

df["time"] = pd.to_numeric(df["time"], errors="coerce")
for col in ["magnitude", "latitude", "longitude", "depth"]:
    df[col] = pd.to_numeric(df[col], errors="coerce")

df = df.dropna(
    subset=["id", "time", "magnitude", "latitude", "longitude"]
).copy()

df = df[
    df["latitude"].between(-90, 90)
    & df["longitude"].between(-180, 180)
].copy()

df = df.sort_values("time").reset_index(drop=True)

# Exclude events without a complete seven-day observation window.
latest_eligible_time = df["time"].max() - LOOKAHEAD_DAYS * 24 * 60 * 60 * 1000
df = df[df["time"] <= latest_eligible_time].copy()
df = df.reset_index(drop=True)

print("Valid events with complete future observation:", len(df))

# Build a spatial index for efficient nearby-event searches.
coordinates_rad = np.radians(df[["latitude", "longitude"]].to_numpy())
tree = BallTree(coordinates_rad, metric="haversine")

times = df["time"].to_numpy()
magnitudes = df["magnitude"].to_numpy()
targets = np.zeros(len(df), dtype=np.int32)

print("Calculating rule-defined future-event counts...")
start = time.perf_counter()

# Process in chunks to limit temporary memory usage.
chunk_size = 1000
lookahead_ms = LOOKAHEAD_DAYS * 24 * 60 * 60 * 1000

for start_idx in range(0, len(df), chunk_size):
    end_idx = min(start_idx + chunk_size, len(df))

    nearby_indices = tree.query_radius(
        coordinates_rad[start_idx:end_idx],
        r=RADIUS_RAD,
    )

    for offset, candidates in enumerate(nearby_indices):
        i = start_idx + offset

        future_mask = (
            (times[candidates] > times[i])
            & (times[candidates] <= times[i] + lookahead_ms)
            & (magnitudes[candidates] < magnitudes[i])
        )

        targets[i] = int(np.sum(future_mask))

    if end_idx % 10000 == 0 or end_idx == len(df):
        print(f"Processed {end_idx:,}/{len(df):,} events")

label_seconds = time.perf_counter() - start

df["future_candidate_count"] = targets
df["event_datetime"] = pd.to_datetime(df["time"], unit="ms", utc=True)

# Chronological split: train on 2022-2024, test on 2025.
train_mask = df["event_datetime"].dt.year.between(2022, 2024)
test_mask = df["event_datetime"].dt.year == 2025

train_df = df[train_mask].copy()
test_df = df[test_mask].copy()

if len(train_df) == 0 or len(test_df) == 0:
    raise ValueError("Training or testing data is empty. Check dataset coverage.")

# Features available at the time of the earthquake.
def make_features(frame):
    dt = frame["event_datetime"]

    month = dt.dt.month.to_numpy()
    day_of_year = dt.dt.dayofyear.to_numpy()

    return pd.DataFrame({
        "magnitude": frame["magnitude"].to_numpy(),
        "depth": frame["depth"].fillna(frame["depth"].median()).to_numpy(),
        "latitude": frame["latitude"].to_numpy(),
        "longitude": frame["longitude"].to_numpy(),
        "month_sin": np.sin(2 * np.pi * month / 12),
        "month_cos": np.cos(2 * np.pi * month / 12),
        "day_sin": np.sin(2 * np.pi * day_of_year / 365.25),
        "day_cos": np.cos(2 * np.pi * day_of_year / 365.25),
    })

X_train = make_features(train_df)
X_test = make_features(test_df)

y_train = train_df["future_candidate_count"].to_numpy()
y_test = test_df["future_candidate_count"].to_numpy()

print("\nTraining events:", len(X_train))
print("Testing events:", len(X_test))
print("Training target mean:", round(float(np.mean(y_train)), 4))
print("Testing target mean:", round(float(np.mean(y_test)), 4))

# Baseline: predict the average training target for every test event.
baseline = DummyRegressor(strategy="mean")
baseline.fit(X_train, y_train)
baseline_predictions = baseline.predict(X_test)

# ML model.
model = HistGradientBoostingRegressor(
    max_iter=150,
    max_leaf_nodes=15,
    learning_rate=0.08,
    l2_regularization=1.0,
    random_state=42,
)
model.fit(X_train, y_train)
model_predictions = model.predict(X_test)

def calculate_metrics(actual, predicted):
    return {
        "mae": float(mean_absolute_error(actual, predicted)),
        "rmse": float(np.sqrt(mean_squared_error(actual, predicted))),
        "r2": float(r2_score(actual, predicted)),
    }

baseline_metrics = calculate_metrics(y_test, baseline_predictions)
model_metrics = calculate_metrics(y_test, model_predictions)

mae_improvement = (
    (baseline_metrics["mae"] - model_metrics["mae"])
    / baseline_metrics["mae"] * 100
    if baseline_metrics["mae"] > 0 else None
)

results = {
    "dataset": str(DATA_PATH),
    "prediction_target": (
        "Count of smaller earthquakes within 100 km and 7 days after an event"
    ),
    "target_is_rule_defined_proxy": True,
    "training_period": "2022-2024",
    "testing_period": "2025",
    "training_events": len(train_df),
    "testing_events": len(test_df),
    "training_target_mean": float(np.mean(y_train)),
    "testing_target_mean": float(np.mean(y_test)),
    "label_generation_seconds": label_seconds,
    "baseline": baseline_metrics,
    "machine_learning_model": model_metrics,
    "mae_improvement_percentage": mae_improvement,
}

print("\n========== ML MODEL BENCHMARK ==========")
print(json.dumps(results, indent=4))

with open(OUTPUT_DIR / "ml_prediction_benchmark.json", "w") as f:
    json.dump(results, f, indent=4)

pd.DataFrame([
    {"model": "Mean baseline", **baseline_metrics},
    {"model": "HistGradientBoostingRegressor", **model_metrics},
]).to_csv(OUTPUT_DIR / "ml_prediction_benchmark.csv", index=False)

print("\nCSV saved:", OUTPUT_DIR / "ml_prediction_benchmark.csv")
print("JSON saved:", OUTPUT_DIR / "ml_prediction_benchmark.json")
