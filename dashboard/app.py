import os
import time
import pandas as pd
import streamlit as st
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="StreamIQ — Live Claims Dashboard",
    page_icon="⚡",
    layout="wide"
)

def get_connection():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA")
    )

def load_data():
    conn = get_connection()
    df = pd.read_sql("""
        SELECT *
        FROM claims_stream
        ORDER BY loaded_at DESC
        LIMIT 500
    """, conn)
    conn.close()
    return df

# --- Header ---
st.title("⚡ StreamIQ — Live Healthcare Claims")
st.caption("Real-time claims pipeline · Kafka → PySpark → Snowflake")
st.divider()

# --- Auto-refresh loop ---
placeholder = st.empty()

while True:
    df = load_data()

    with placeholder.container():

        # --- KPI Row ---
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total Claims", f"{len(df):,}")
        col2.metric("Total Value", f"${df['CLAIM_AMOUNT'].sum():,.0f}")
        col3.metric("Duplicates Flagged", int((df['DUPLICATE_FLAG'] == 'DUPLICATE').sum()))
        col4.metric("High Risk Claims", int((df['RISK_FLAG'] == 'HIGH').sum()))

        st.divider()

        # --- Charts Row ---
        chart_col1, chart_col2 = st.columns(2)

        with chart_col1:
            st.subheader("📊 Claims by Insurer")
            insurer_counts = df['INSURER'].value_counts().reset_index()
            insurer_counts.columns = ['Insurer', 'Count']
            st.bar_chart(insurer_counts.set_index('Insurer'))

        with chart_col2:
            st.subheader("🚦 Risk Flag Breakdown")
            risk_counts = df['RISK_FLAG'].value_counts().reset_index()
            risk_counts.columns = ['Risk Level', 'Count']
            st.bar_chart(risk_counts.set_index('Risk Level'))

        st.divider()

        # --- Claims by Status ---
        st.subheader("📋 Claims by Status")
        status_counts = df['STATUS'].value_counts().reset_index()
        status_counts.columns = ['Status', 'Count']
        st.bar_chart(status_counts.set_index('Status'))

        st.divider()

        # --- Live Feed Table ---
        st.subheader("🔴 Live Claims Feed")
        st.dataframe(
            df[['CLAIM_ID', 'INSURER', 'CLAIM_AMOUNT', 'STATUS', 'RISK_FLAG', 'DUPLICATE_FLAG', 'LOADED_AT']],
            use_container_width=True,
            hide_index=True
        )

        st.caption(f"🔄 Last refreshed: {pd.Timestamp.now().strftime('%H:%M:%S')} · Auto-refreshing every 5s")

    time.sleep(5)