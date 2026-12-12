
import pandas as pd

path = "data/historical/earthquakes_2022_2028_context.parquet"

df = pd.read_parquet(path)

df["event_date"] = pd.to_datetime(
    df["time"], unit="ms", utc=True
)

print("TOTAL RECORDS:", len(df))
print("DATE RANGE:", df["event_date"].min(), "to", df["event_date"].max())
print("DUPLICATE IDs:", df["id"].duplicated().sum())
print("MISSING IDs:", df["id"].isna().sum())
print("MISSING MAGNITUDES:", df["magnitude"].isna().sum())
print("MISSING COORDINATES:", df[["longitude", "latitude"]].isna().any(axis=1).sum())

print("\nYEARLY EVENT COUNTS:")
print(df.groupby(df["event_date"].dt.year).size())

print("\nMAGNITUDE RANGE:")
print(df["magnitude"].min(), "to", df["magnitude"].max())
