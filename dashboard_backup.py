import streamlit as st
import pandas as pd
import plotly.express as px
from pathlib import Path

st.set_page_config(
    page_title="Supply Chain Analytics",
    page_icon="📦",
    layout="wide"
)

st.markdown("""
<style>
.block-container {padding-top: 1.5rem; padding-bottom: 2rem;}
[data-testid="stMetric"] {
    background: #F5F7FB;
    border: 1px solid #E4E9F2;
    padding: 18px;
    border-radius: 12px;
}
div[data-testid="stMetric"] label {color: #536179;}
h1, h2, h3 {color: #172033;}
</style>
""", unsafe_allow_html=True)

@st.cache_data
def load_results():
    path = Path("results/city_counts.tsv")
    if not path.exists():
        return pd.DataFrame(columns=["City", "Deliveries"])
    data = pd.read_csv(
        path, sep="\t", header=None,
        names=["City", "Deliveries"]
    )
    data["Deliveries"] = pd.to_numeric(
        data["Deliveries"], errors="coerce"
    )
    return data.dropna().sort_values("Deliveries", ascending=False)

df = load_results()

if df.empty:
    st.error("MapReduce results not found. Check results/city_counts.tsv.")
    st.stop()

total = int(df["Deliveries"].sum())
top = df.iloc[0]
share = top["Deliveries"] / total * 100 if total else 0

with st.sidebar:
    st.title("📦 Logistics")
    st.caption("Analytics Control Panel")
    st.divider()
    st.subheader("Filters")
    search = st.text_input("Search city", placeholder="Type a city name")
    selected_cities = st.multiselect(
        "Compare cities",
        options=df["City"].tolist(),
        default=df["City"].tolist()
    )
    chart_type = st.radio(
        "Chart type",
        ["Bar chart", "Pie chart"],
        horizontal=False
    )
    st.divider()
    st.caption("Data source: Hadoop MapReduce")
    st.caption("HDFS: /supply-chain/input")
    st.caption("Output: /supply-chain/output")

st.title("Supply Chain & Logistics Analytics")
st.write("Delivery volume overview powered by Hadoop HDFS and MapReduce.")
st.caption("Dataset: LaDe delivery records • Aggregated city-level results")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Total Deliveries", f"{total:,}")
c2.metric("Cities Analyzed", f"{len(df):,}")
c3.metric("Highest-Volume City", str(top["City"]))
c4.metric("Top City Share", f"{share:.1f}%")

st.divider()

filtered = df[df["City"].isin(selected_cities)].copy()
if search.strip():
    filtered = filtered[
        filtered["City"].str.contains(search.strip(), case=False, na=False)
    ]

left, right = st.columns([1.7, 1])

with left:
    st.subheader("Delivery Volume by City")
    if filtered.empty:
        st.info("No cities match the selected filters.")
    elif chart_type == "Bar chart":
        fig = px.bar(
            filtered.sort_values("Deliveries", ascending=True),
            x="Deliveries", y="City", orientation="h",
            text="Deliveries",
            color="Deliveries",
            color_continuous_scale=["#BFDBFE", "#2563EB"],
            labels={"Deliveries": "Delivery records", "City": ""}
        )
        fig.update_traces(texttemplate="%{text:,.0f}", textposition="outside")
        fig.update_layout(
            template="plotly_white",
            coloraxis_showscale=False,
            margin=dict(l=10, r=30, t=20, b=10),
            xaxis=dict(showgrid=True, gridcolor="#E8EDF5"),
            yaxis=dict(showgrid=False)
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        fig = px.pie(
            filtered, names="City", values="Deliveries",
            hole=0.48, color_discrete_sequence=px.colors.qualitative.Pastel
        )
        fig.update_traces(textposition="inside", textinfo="percent+label")
        fig.update_layout(template="plotly_white", margin=dict(t=20, b=10))
        st.plotly_chart(fig, use_container_width=True)

with right:
    st.subheader("City Share")
    if not filtered.empty:
        share_df = filtered.copy()
        share_df["Share (%)"] = (
            share_df["Deliveries"] / total * 100
        ).round(2)
        st.dataframe(
            share_df[["City", "Deliveries", "Share (%)"]],
            hide_index=True,
            use_container_width=True
        )
        st.download_button(
            "⬇ Download filtered CSV",
            data=filtered.to_csv(index=False).encode("utf-8"),
            file_name="city_delivery_analytics.csv",
            mime="text/csv",
            use_container_width=True
        )

st.divider()
st.subheader("MapReduce Results Explorer")
st.write("Search, filter and inspect the city-level results produced by your Hadoop job.")
st.dataframe(
    filtered,
    hide_index=True,
    use_container_width=True,
    column_config={
        "City": st.column_config.TextColumn("City"),
        "Deliveries": st.column_config.NumberColumn(
            "Delivery Records", format="%d"
        )
    }
)

st.subheader("Hadoop Processing Workflow")
w1, w2, w3, w4 = st.columns(4)
w1.info("**1. Dataset**\n\nLaDe delivery records")
w2.info("**2. HDFS**\n\nStores input data")
w3.info("**3. MapReduce**\n\nCounts records by city")
w4.info("**4. Dashboard**\n\nVisualizes output")

st.caption(
    "Note: Metrics and charts are based on the saved MapReduce output. "
    "They are not live tracking or real-time delivery status."
)
