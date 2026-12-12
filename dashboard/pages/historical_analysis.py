
import streamlit as st
import pandas as pd
import plotly.express as px

from utils.historical_data import (
    load_historical_catalogue,
    load_2025_catalogue,
    load_2025_cluster_memberships,
    load_2025_cluster_summaries,
    load_all_members_of_2025_clusters,
    load_unclustered_2025_events,
    attach_event_coordinates,
)

st.set_page_config(
    page_title="Historical Earthquake Analysis",
    page_icon="📊",
    layout="wide",
)

st.title("📊 Historical Earthquake & Aftershock Analysis")
st.caption(
    "Historical catalogue analysis using a Gardner–Knopoff-inspired "
    "declustering approach."
)

@st.cache_data
def load_data():
    catalogue = load_historical_catalogue()
    catalogue_2025 = load_2025_catalogue()
    memberships = load_2025_cluster_memberships()
    summaries = load_2025_cluster_summaries()
    all_members = load_all_members_of_2025_clusters()
    unclustered = load_unclustered_2025_events()

    memberships = attach_event_coordinates(memberships, catalogue)
    all_members = attach_event_coordinates(all_members, catalogue)

    return (
        catalogue,
        catalogue_2025,
        memberships,
        summaries,
        all_members,
        unclustered,
    )


try:
    (
        catalogue,
        catalogue_2025,
        memberships,
        summaries,
        all_members,
        unclustered,
    ) = load_data()

except Exception as error:
    st.error(f"Could not load historical data: {error}")
    st.info(
        "Check that the historical Parquet files are present "
        "in the data/historical and data/experiments folders."
    )
    st.stop()


# --------------------------------------------------
# DATA OVERVIEW
# --------------------------------------------------

st.header("1. Historical Catalogue Overview")

year_counts = (
    pd.to_datetime(catalogue["time"], utc=True)
    .dt.year
    .value_counts()
    .sort_index()
)

col1, col2, col3 = st.columns(3)

col1.metric("Historical Earthquakes", f"{len(catalogue):,}")
col2.metric("2025 Earthquakes", f"{len(catalogue_2025):,}")
col3.metric("Clusters Containing 2025 Events", f"{len(summaries):,}")

year_chart = pd.DataFrame({
    "Year": year_counts.index.astype(str),
    "Earthquakes": year_counts.values,
})

fig = px.bar(
    year_chart,
    x="Year",
    y="Earthquakes",
    title="Earthquake Events by Year",
    text_auto=True,
)
st.plotly_chart(fig, use_container_width=True)


# --------------------------------------------------
# 2025 CLUSTERING RESULTS
# --------------------------------------------------

st.header("2. 2025 Declustering Results")

clustered_count = (
    memberships["event_id"].nunique()
    if "event_id" in memberships.columns
    else 0
)

unclustered_count = len(unclustered)
total_2025 = len(catalogue_2025)

percentage = (
    clustered_count / total_2025 * 100
    if total_2025
    else 0
)

col1, col2, col3, col4 = st.columns(4)

col1.metric("2025 Events", f"{total_2025:,}")
col2.metric("Clustered 2025 Events", f"{clustered_count:,}")
col3.metric("Unclustered Events", f"{unclustered_count:,}")
col4.metric("Clustered Percentage", f"{percentage:.2f}%")

st.caption(
    "Clustered events are candidate assignments produced by the "
    "implemented declustering algorithm, not confirmed physical aftershocks."
)

distribution = pd.DataFrame({
    "Category": ["Clustered", "Unclustered"],
    "Events": [clustered_count, unclustered_count],
})

fig = px.pie(
    distribution,
    names="Category",
    values="Events",
    title="2025 Earthquake Clustering Distribution",
    hole=0.45,
)
st.plotly_chart(fig, use_container_width=True)


# --------------------------------------------------
# CLUSTER MAP
# --------------------------------------------------

st.header("3. Geographic Distribution of Cluster Members")

map_data = memberships.dropna(
    subset=["latitude", "longitude"]
).copy()

if not map_data.empty:
    fig = px.scatter_geo(
        map_data,
        lat="latitude",
        lon="longitude",
        color="event_magnitude",
        hover_name="event_id",
        hover_data=["mainshock_id", "distance_km"],
        color_continuous_scale="Turbo",
        title="Geographic Distribution of 2025 Cluster Members",
    )
    fig.update_geos(
        showland=True,
        showcountries=True,
        showocean=True,
    )
    st.plotly_chart(fig, use_container_width=True)
else:
    st.warning("No coordinate data available for the cluster map.")


# --------------------------------------------------
# MAGNITUDE ANALYSIS
# --------------------------------------------------

st.header("4. Earthquake Magnitude Analysis")

if "magnitude" in catalogue.columns:
    fig = px.histogram(
        catalogue,
        x="magnitude",
        nbins=40,
        title="Historical Earthquake Magnitude Distribution",
        labels={"magnitude": "Magnitude"},
    )
    st.plotly_chart(fig, use_container_width=True)


# --------------------------------------------------
# CLUSTER SIZE ANALYSIS
# --------------------------------------------------

st.header("5. Cluster Size Analysis")

if "event_count" in summaries.columns:
    fig = px.histogram(
        summaries,
        x="event_count",
        nbins=50,
        title="Distribution of Cluster Sizes",
        labels={"event_count": "Events per Cluster"},
    )
    st.plotly_chart(fig, use_container_width=True)

    st.write("Largest candidate clusters")

    display_columns = [
        column for column in [
            "mainshock_id",
            "mainshock_magnitude",
            "event_count",
            "potential_aftershock_count",
            "left_censored",
            "right_censored",
        ]
        if column in summaries.columns
    ]

    st.dataframe(
        summaries.sort_values(
            "event_count", ascending=False
        )[display_columns].head(20),
        use_container_width=True,
    )


# --------------------------------------------------
# BENCHMARK RESULTS
# --------------------------------------------------

st.header("6. Algorithm Scalability Benchmark")

st.write(
    "Comparison of the original implementation and the "
    "BallTree-optimized implementation on identical samples."
)

try:
    from pathlib import Path
    from utils.historical_data import get_data_directory

    benchmark_path = (
        get_data_directory()
        / "experiments"
        / "original_vs_optimized_benchmark.csv"
    )

    benchmark = pd.read_csv(benchmark_path)

    st.dataframe(benchmark, use_container_width=True)

    numeric_columns = benchmark.select_dtypes(
        include="number"
    ).columns.tolist()

    if numeric_columns:
        st.caption(
            "The benchmark CSV contains the measured values. "
            "Interpret speedups in the context of the tested sample sizes."
        )

except Exception as error:
    st.warning(f"Could not load benchmark results: {error}")


# --------------------------------------------------
# RAW DATA
# --------------------------------------------------

st.header("7. Explore Cluster Memberships")

with st.expander("View 2025 cluster memberships"):
    st.dataframe(memberships, use_container_width=True)

with st.expander("View all members of clusters containing 2025 events"):
    st.dataframe(all_members, use_container_width=True)

with st.expander("View unclustered 2025 earthquakes"):
    st.dataframe(unclustered, use_container_width=True)

st.divider()

st.caption(
    "Data source: USGS earthquake catalogue. "
    "Declustering: simplified Gardner–Knopoff-inspired implementation. "
    "Cluster membership should be interpreted as a candidate analytical result."
)
