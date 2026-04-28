import streamlit as st
import pandas as pd

st.set_page_config(
page_title="Fraud Detection Dashboard",
layout="wide"
)

st.title("🚨 Real-Time Fraud Detection Dashboard")

try:
    df = pd.read_parquet(
    "stream_data/realtime_output/fraud_demo.parquet"
    )

    c1,c2=st.columns(2)

    c1.metric(
    "Total Transaksi",
    len(df)
    )

    c2.metric(
    "Fraud Detected",
    len(
      df[df["status"]=="FRAUD"]
    )
    )

    st.subheader("Latest Transactions")
    st.dataframe(
      df,
      use_container_width=True
    )

    st.subheader("Fraud Distribution")
    st.bar_chart(
      df["status"].value_counts()
    )

except Exception as e:
    st.error(f"Error: {e}")
