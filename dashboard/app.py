
import os
import json
import streamlit as st
import pandas as pd
import plotly.express as px
from pymongo import MongoClient
from streamlit_autorefresh import st_autorefresh


# ==========================================
# Page Configuration
# ==========================================

st.set_page_config(
    page_title="Smart Water Quality Monitoring",
    page_icon="💧",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ==========================================
# Custom Dashboard Design
# ==========================================

st.markdown("""
<style>

.stApp {
    background-color: #f0f7fc;
    color: #16324f;
}

[data-testid="stHeader"] {
    background-color: #f0f7fc;
}

[data-testid="stSidebar"] {
    background-color: #e4f1fb;
}

[data-testid="stSidebar"] h2,
[data-testid="stSidebar"] h3,
[data-testid="stSidebar"] p,
[data-testid="stSidebar"] label {
    color: #16324f;
}

.block-container {
    padding-top: 2rem;
    padding-bottom: 2rem;
}

.dashboard-header {
    background: linear-gradient(
        120deg, #073b66, #087eae, #21b5d5
    );
    padding: 30px;
    border-radius: 18px;
    color: white;
    margin-bottom: 24px;
}

.dashboard-header h1 {
    color: white;
    font-size: 34px;
    margin: 0;
    padding: 0;
}

.dashboard-header p {
    color: #e0f7ff;
    font-size: 16px;
    margin-top: 10px;
}

[data-testid="stMetric"] {
    background-color: white;
    border: 1px solid #dbeaf5;
    border-left: 5px solid #0891b2;
    border-radius: 12px;
    padding: 20px;
    box-shadow: 0 3px 10px rgba(0, 50, 90, 0.06);
}

[data-testid="stMetricValue"] {
    color: #075985;
}

[data-testid="stMetricLabel"] {
    color: #475569;
}

h2, h3 {
    color: #16324f !important;
}

.stButton > button {
    background-color: #087eae;
    color: white;
    border: none;
    border-radius: 8px;
    width: 100%;
}

.stButton > button:hover {
    background-color: #075985;
    color: white;
}

[data-testid="stPlotlyChart"] {
    background-color: white;
    border-radius: 14px;
    padding: 10px;
}

.footer {
    text-align: center;
    color: #64748b;
    padding: 20px;
    font-size: 13px;
}

</style>
""", unsafe_allow_html=True)


# ==========================================
# Dashboard Header
# ==========================================

st.markdown("""
<div class="dashboard-header">
    <h1>💧 Smart Water Quality Monitoring</h1>
    <p>
        Intelligent Water Quality Analytics
        &amp; Sensor Monitoring Dashboard
    </p>
    <p>
        Apache Kafka · Apache Spark · MongoDB · Streamlit
    </p>
</div>
""", unsafe_allow_html=True)


# ==========================================
# Configuration
# ==========================================

mongo_uri = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb:27017"
)

analytics_path = os.getenv(
    "ANALYTICS_PATH",
    "/analytics/results"
)

sensor_colors = {
    "S01": "#0284c7",
    "S02": "#06b6d4",
    "S03": "#6366f1",
    "S04": "#14b8a6",
    "S05": "#f59e0b"
}


# ==========================================
# Helper Functions
# ==========================================

def load_spark_snapshot():

    snapshot_path = os.path.join(
        analytics_path,
        "snapshot.json"
    )

    with open(
        snapshot_path,
        "r",
        encoding="utf-8"
    ) as file:

        return json.load(file)


def style_chart(fig, height=380):

    fig.update_layout(
        template="plotly_white",
        paper_bgcolor="white",
        plot_bgcolor="white",
        font=dict(
            family="Arial",
            color="#334155",
            size=13
        ),
        height=height,
        margin=dict(
            l=30,
            r=30,
            t=35,
            b=30
        ),
        legend_title_text=""
    )

    fig.update_xaxes(
        gridcolor="#e2e8f0"
    )

    fig.update_yaxes(
        gridcolor="#e2e8f0"
    )

    return fig


# ==========================================
# Sidebar Controls
# ==========================================

st.sidebar.title("💧 Control Panel")

st.sidebar.caption(
    "Water Quality Monitoring System"
)

st.sidebar.divider()

st.sidebar.header("Refresh Settings")

auto_refresh = st.sidebar.checkbox(
    "Enable Auto Refresh",
    value=True
)

if auto_refresh:

    st_autorefresh(
        interval=10000,
        key="dashboard_refresh"
    )

    st.sidebar.success(
        "Auto Refresh: Enabled"
    )

    st.sidebar.caption(
        "Dashboard refreshes every 10 seconds."
    )

else:

    st.sidebar.info(
        "Auto Refresh: Disabled"
    )


if st.sidebar.button("🔄 Refresh Data"):
    st.rerun()


# ==========================================
# MongoDB Connection
# ==========================================

try:

    with MongoClient(
        mongo_uri,
        serverSelectionTimeoutMS=5000
    ) as client:

        db = client["water_quality"]
        collection = db["sensor_readings"]

        client.admin.command("ping")

        records = list(
            collection.find({}, {"_id": 0})
        )

    df = pd.DataFrame(records)

except Exception as e:

    st.error(f"MongoDB connection failed: {e}")
    st.stop()


# ==========================================
# Load Spark SQL Analytics
# ==========================================

try:

    snapshot = load_spark_snapshot()

    general_stats = pd.DataFrame(
        snapshot["general_statistics"]
    )

    quality_status = pd.DataFrame(
        snapshot["quality_status"],
        columns=["status", "total"]
    )

    sensor_stats = pd.DataFrame(
        snapshot["sensor_statistics"]
    )

    alerts = pd.DataFrame(
        snapshot["alert_frequency"],
        columns=["alert", "frequency"]
    )

    updated_at = pd.to_datetime(
        snapshot["generated_at"],
        utc=True
    ).tz_convert("Asia/Hebron")

except Exception as e:

    st.error(f"Spark SQL results unavailable: {e}")
    st.stop()


# ==========================================
# System Status
# ==========================================

st.subheader("System Status")

status1, status2, status3 = st.columns(3)

with status1:

    st.success("🟢 MongoDB Connected")

with status2:

    st.success("🟢 Spark SQL Results Loaded")

with status3:

    if auto_refresh:
        st.success("🟢 Auto Refresh Enabled")
    else:
        st.info("⚪ Auto Refresh Disabled")


st.caption(
    f"Last analytics update: "
    f"{updated_at.strftime('%Y-%m-%d %H:%M:%S')} "
    f"(Palestine time)"
)

if df.empty:

    st.warning("No sensor readings available yet.")
    st.stop()

df["timestamp"] = pd.to_datetime(
    df["timestamp"],
    utc=True
)


# ==========================================
# General Statistics
# ==========================================

stats = general_stats.iloc[0]

total = int(stats["total_readings"])

normal = int(
    quality_status.loc[
        quality_status["status"] == "Normal",
        "total"
    ].sum()
)

abnormal = int(
    quality_status.loc[
        quality_status["status"] == "Abnormal",
        "total"
    ].sum()
)

abnormal_rate = (
    abnormal / total * 100
    if total > 0 else 0
)

if total != len(df):

    st.warning(
        "Spark analytics and MongoDB record counts "
        "differ. Analytics may need updating."
    )


# ==========================================
# Water Quality Overview
# ==========================================

st.divider()

st.header("📊 Water Quality Overview")

st.caption(
    "Aggregated analytics generated by Apache Spark SQL."
)

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "📡 Total Readings",
    f"{total:,}"
)

c2.metric(
    "✅ Normal Readings",
    f"{normal:,}"
)

c3.metric(
    "⚠️ Abnormal Readings",
    f"{abnormal:,}"
)

c4.metric(
    "📈 Abnormal Rate",
    f"{abnormal_rate:.2f}%"
)


# ==========================================
# Average Measurements
# ==========================================

st.divider()

st.header("🧪 Average Measurements")


def format_average(key, unit=""):

    value = stats.get(key)

    if pd.isna(value):
        return "N/A"

    return f"{value:.2f}{unit}"


c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "Average pH",
    format_average("avg_ph")
)

c2.metric(
    "Average Turbidity",
    format_average("avg_turbidity", " NTU")
)

c3.metric(
    "Average TDS",
    format_average("avg_tds", " ppm")
)

c4.metric(
    "Average Temperature",
    format_average("avg_temperature", " °C")
)


# ==========================================
# Water Quality Analytics
# ==========================================

st.divider()

st.header("📉 Water Quality Analytics")

left, right = st.columns(2)


with left:

    st.subheader("Water Quality Distribution")

    fig = px.pie(
        quality_status,
        names="status",
        values="total",
        hole=0.60,
        color="status",
        color_discrete_map={
            "Normal": "#10b981",
            "Abnormal": "#ef4444"
        }
    )

    fig.update_traces(
        textposition="inside",
        textinfo="percent"
    )

    fig.add_annotation(
        text=f"{total:,}<br>Total",
        x=0.5,
        y=0.5,
        font_size=18,
        showarrow=False
    )

    fig = style_chart(fig)

    st.plotly_chart(
        fig,
        use_container_width=True
    )


with right:

    st.subheader("Alert Frequency")

    if alerts.empty:

        st.info("No abnormal alerts available.")

    else:

        fig = px.bar(
            alerts.sort_values(
                "frequency",
                ascending=True
            ),
            x="frequency",
            y="alert",
            orientation="h",
            text="frequency",
            color_discrete_sequence=["#0284c7"],
            labels={
                "alert": "Alert Category",
                "frequency": "Frequency"
            }
        )

        fig.update_traces(
            textposition="outside",
            cliponaxis=False
        )

        fig = style_chart(fig)

        st.plotly_chart(
            fig,
            use_container_width=True
        )


# ==========================================
# Sensor Performance
# ==========================================

st.divider()

st.header("📡 Sensor Performance")

st.subheader("Abnormal Readings by Sensor")

if sensor_stats.empty:

    st.info("No sensor statistics available.")

else:

    fig = px.bar(
        sensor_stats,
        x="sensor_id",
        y="abnormal_readings",
        color="sensor_id",
        color_discrete_map=sensor_colors,
        text="abnormal_readings",
        labels={
            "sensor_id": "Sensor",
            "abnormal_readings": "Abnormal Readings"
        }
    )

    fig.update_traces(
        textposition="outside",
        cliponaxis=False
    )

    fig = style_chart(fig)

    fig.update_layout(
        showlegend=False
    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )


with st.expander("📋 View Detailed Sensor Statistics"):

    st.dataframe(
        sensor_stats,
        use_container_width=True,
        hide_index=True
    )


# ==========================================
# MongoDB Sensor Filters
# ==========================================

st.sidebar.divider()

st.sidebar.header("Sensor Filters")

st.sidebar.caption(
    "Filters apply to MongoDB readings below."
)

available_sensors = sorted(
    df["sensor_id"].unique()
)

sensors = st.sidebar.multiselect(
    "Select Sensors",
    available_sensors,
    default=available_sensors
)

st.sidebar.metric(
    "Available Sensors",
    len(available_sensors)
)

st.sidebar.metric(
    "Selected Sensors",
    len(sensors)
)

filtered_df = df[
    df["sensor_id"].isin(sensors)
]


# ==========================================
# Sidebar Technology Stack
# ==========================================

st.sidebar.divider()

st.sidebar.header("Technology Stack")

st.sidebar.markdown("""
- Apache Kafka
- Apache Spark
- Spark SQL
- MongoDB
- Streamlit
- Docker
""")


# ==========================================
# MongoDB Sensor Readings
# ==========================================

st.divider()

st.header("🔍 Sensor Data Explorer")

st.caption(
    "Sensor readings retrieved directly from MongoDB."
)

if filtered_df.empty:

    st.warning("No readings for selected sensors.")
    st.stop()


# ==========================================
# Measurement Trends
# ==========================================

st.subheader("Sensor Measurements Over Time")

measurement_labels = {
    "ph": "pH",
    "turbidity": "Turbidity (NTU)",
    "tds": "TDS (ppm)",
    "temperature": "Temperature (°C)"
}

measurement = st.selectbox(
    "Select Measurement",
    list(measurement_labels.keys()),
    format_func=lambda x: measurement_labels[x]
)

fig = px.line(
    filtered_df.sort_values("timestamp"),
    x="timestamp",
    y=measurement,
    color="sensor_id",
    color_discrete_map=sensor_colors,
    labels={
        "timestamp": "Timestamp (UTC)",
        measurement: measurement_labels[measurement],
        "sensor_id": "Sensor"
    }
)

fig = style_chart(
    fig,
    height=450
)

fig.update_layout(
    hovermode="x unified"
)

st.plotly_chart(
    fig,
    use_container_width=True
)


# ==========================================
# Recent Sensor Readings
# ==========================================

st.subheader("📋 Recent Sensor Readings")

st.dataframe(
    filtered_df.sort_values(
        "timestamp",
        ascending=False
    ).head(100),
    use_container_width=True,
    hide_index=True,
    column_config={
        "timestamp": st.column_config.DatetimeColumn(
            "Timestamp (UTC)"
        ),
        "sensor_id": "Sensor ID",
        "ph": st.column_config.NumberColumn(
            "pH",
            format="%.2f"
        ),
        "turbidity": st.column_config.NumberColumn(
            "Turbidity (NTU)",
            format="%.2f"
        ),
        "tds": st.column_config.NumberColumn(
            "TDS (ppm)",
            format="%.2f"
        ),
        "temperature": st.column_config.NumberColumn(
            "Temperature (°C)",
            format="%.2f"
        ),
        "alert_category": "Alert Category",
        "is_abnormal": st.column_config.CheckboxColumn(
            "Abnormal"
        )
    }
)


# ==========================================
# Footer
# ==========================================

st.divider()

st.markdown("""
<div class="footer">
    <strong>Smart Water Quality Monitoring System</strong>
    <br>
    Big Data Project
    <br>
    Apache Kafka | Apache Spark | MongoDB | Streamlit
</div>
""", unsafe_allow_html=True)
