"""
Streamlit dashboard reading the dbt marts in Amazon RDS for SQL Server:

- Historical (OpenAQ) air-quality KPIs
- Live (OpenSky) flight-tracking KPIs
- Combined flight-activity and air-quality correlation charts
"""

import os

import pandas as pd
import plotly.express as px
import pyodbc
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

SCHEMA = "dbo"

# Reused from the project's validated categorical/sequential palette.
COUNTRY_COLORS = {
    "US": "#2a78d6",
    "PK": "#1baf7a",
}
SEQUENTIAL_BLUE = "#2a78d6"

st.set_page_config(
    page_title="Air Quality & Flight Tracking Dashboard",
    layout="wide",
)


@st.cache_resource
def get_connection() -> pyodbc.Connection:
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.environ['RDS_SQL_SERVER']},{os.environ['RDS_SQL_PORT']};"
        f"DATABASE={os.environ['RDS_SQL_DATABASE']};"
        f"UID={os.environ['RDS_SQL_USER']};"
        f"PWD={os.environ['RDS_SQL_PASSWORD']};"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
        "Connection Timeout=30;"
    )
    return pyodbc.connect(conn_str)


def run_query(sql: str) -> pd.DataFrame:
    return pd.read_sql(sql, get_connection())


@st.cache_data(ttl=60)
def load_daily_summary() -> pd.DataFrame:
    return run_query(f"SELECT * FROM {SCHEMA}.mart_openaq_daily_summary")


@st.cache_data(ttl=60)
def load_most_polluted_days() -> pd.DataFrame:
    return run_query(f"SELECT * FROM {SCHEMA}.mart_openaq_most_polluted_days")


@st.cache_data(ttl=30)
def load_latest_flights() -> pd.DataFrame:
    return run_query(f"SELECT * FROM {SCHEMA}.mart_opensky_latest")


@st.cache_data(ttl=60)
def load_correlation() -> pd.DataFrame:
    return run_query(f"SELECT * FROM {SCHEMA}.mart_flight_air_quality_correlation")


def format_pollutant(value: float) -> str:
    """
    Gas pollutants (NO2, O3, SO2, CO) are reported in ppm.
    Small values (e.g. 0.008) would appear as 0.0 with one decimal
    place, so use four decimals for values below 1.
    """
    if pd.isna(value):
        return "—"

    return f"{value:.4f}" if abs(value) < 1 else f"{value:.1f}"


st.title("Air Quality & Flight Tracking Dashboard")

tab_historical, tab_live, tab_combined = st.tabs(
    [
        "Historical (OpenAQ)",
        "Live (OpenSky)",
        "Combined",
    ]
)

# -------------------------------------------------------------------
# Historical Dashboard
# -------------------------------------------------------------------

with tab_historical:
    daily = load_daily_summary()

    if daily.empty:
        st.info(
            "No OpenAQ data yet - run the batch pipeline "
            "(dlt -> Spark -> RDS) first."
        )
    else:
        pollutants = ["pm25", "pm10", "no2", "o3"]

        cols = st.columns(len(pollutants))

        for col, pollutant in zip(cols, pollutants):
            avg_value = (
                daily.loc[daily["parameter"] == pollutant, "avg_value"]
                .mean()
            )
            col.metric(
                pollutant.upper(),
                format_pollutant(avg_value),
            )

        st.subheader("Pollution Trend")

        parameter = st.selectbox(
            "Parameter",
            pollutants,
            key="trend_parameter",
        )

        trend = (
            daily[daily["parameter"] == parameter]
            .groupby("reading_date", as_index=False)["avg_value"]
            .mean()
            .sort_values("reading_date")
        )

        if trend.empty:
            st.info(f"No {parameter.upper()} readings yet.")
        else:
            fig = px.line(
                trend,
                x="reading_date",
                y="avg_value",
                markers=True,
            )
            fig.update_traces(line_color=SEQUENTIAL_BLUE)
            fig.update_layout(
                xaxis_title="Date",
                yaxis_title=parameter.upper(),
            )

            st.plotly_chart(fig, use_container_width=True)

        st.subheader("Most Polluted Days (PM2.5)")

        polluted = load_most_polluted_days()

        if polluted.empty:
            st.info("No PM2.5 readings yet.")
        else:
            polluted = polluted.copy()

            polluted["label"] = (
                polluted["location_name"]
                + " ("
                + polluted["reading_date"].astype(str)
                + ")"
            )

            fig2 = px.bar(
                polluted,
                x="label",
                y="avg_pm25",
            )

            fig2.update_traces(marker_color=SEQUENTIAL_BLUE)
            fig2.update_layout(
                xaxis_title="Location / Date",
                yaxis_title="Average PM2.5",
            )

            st.plotly_chart(fig2, use_container_width=True)

            st.dataframe(
                polluted.drop(columns="label"),
                use_container_width=True,
            )

# -------------------------------------------------------------------
# Live Flight Dashboard
# -------------------------------------------------------------------

with tab_live:
    if st.button("Refresh Now"):
        load_latest_flights.clear()

    latest = load_latest_flights()

    if latest.empty:
        st.info(
            "No OpenSky data yet - start the producer, consumer, "
            "and Spark batch job first."
        )
    else:
        st.metric(
            "Aircraft Currently Tracked",
            len(latest),
        )

        for _, row in latest.sort_values("origin_country").iterrows():
            st.subheader(
                f"{row['callsign'] or row['icao24']} "
                f"({row['origin_country']})"
            )

            c1, c2, c3, c4, c5 = st.columns(5)

            c1.metric(
                "Altitude (m)",
                (
                    f"{row['baro_altitude']:.0f}"
                    if pd.notna(row["baro_altitude"])
                    else "—"
                ),
            )

            c2.metric(
                "Ground Speed (m/s)",
                (
                    f"{row['velocity']:.1f}"
                    if pd.notna(row["velocity"])
                    else "—"
                ),
            )

            c3.metric(
                "Heading (°)",
                (
                    f"{row['true_track']:.0f}"
                    if pd.notna(row["true_track"])
                    else "—"
                ),
            )

            c4.metric(
                "Vertical Rate (m/s)",
                (
                    f"{row['vertical_rate']:.1f}"
                    if pd.notna(row["vertical_rate"])
                    else "—"
                ),
            )

            c5.metric(
                "On Ground",
                "Yes" if row["on_ground"] else "No",
            )

# -------------------------------------------------------------------
# Combined Dashboard
# -------------------------------------------------------------------

with tab_combined:
    corr = load_correlation()

    if corr.empty:
        st.info(
            "Load both OpenAQ and OpenSky datasets before "
            "combined KPIs can be displayed."
        )
    else:
        pairs = [
            (
                "flight_count",
                "avg_pm25",
                "Flight Count vs PM2.5",
                "Flights Tracked",
                "Average PM2.5",
            ),
            (
                "avg_altitude",
                "avg_pm25",
                "Average Altitude vs PM2.5",
                "Average Altitude (m)",
                "Average PM2.5",
            ),
            (
                "avg_velocity",
                "avg_pm10",
                "Average Ground Speed vs PM10",
                "Average Ground Speed (m/s)",
                "Average PM10",
            ),
            (
                "flight_count",
                "avg_no2",
                "Flight Count vs NO2",
                "Flights Tracked",
                "Average NO2",
            ),
        ]

        cols = st.columns(2)

        for i, (x, y, title, x_label, y_label) in enumerate(pairs):
            data = corr.dropna(subset=[x, y])

            fig = px.scatter(
                data,
                x=x,
                y=y,
                color="country",
                color_discrete_map=COUNTRY_COLORS,
                title=title,
            )

            fig.update_layout(
                xaxis_title=x_label,
                yaxis_title=y_label,
                legend_title="Country",
            )

            cols[i % 2].plotly_chart(
                fig,
                use_container_width=True,
            )