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

# ---------- Interactive Advanced Analytics ----------
st.divider()
st.header("📊 Advanced Delivery Analytics")
st.caption("Explore delivery distribution, compare cities and export insights.")

analytics_tab1, analytics_tab2, analytics_tab3 = st.tabs(
    ["City Comparison", "Performance Insights", "Data Explorer"]
)

with analytics_tab1:
    cities_available = df["City"].dropna().unique().tolist()
    chosen_cities = st.multiselect(
        "Select cities to compare",
        options=cities_available,
        default=cities_available
    )

    comparison = df[df["City"].isin(chosen_cities)].copy()
    comparison = comparison.sort_values("Deliveries", ascending=False)

    if comparison.empty:
        st.info("Select at least one city to see the comparison.")
    else:
        comparison_total = comparison["Deliveries"].sum()

        fig_compare = px.bar(
            comparison,
            x="City",
            y="Deliveries",
            text="Deliveries",
            color="Deliveries",
            color_continuous_scale=["#BFDBFE", "#1D4ED8"],
            title="Delivery Volume by Selected City"
        )
        fig_compare.update_traces(
            texttemplate="%{text:,.0f}",
            textposition="outside"
        )
        fig_compare.update_layout(
            template="plotly_white",
            coloraxis_showscale=False,
            xaxis_title="City",
            yaxis_title="Delivery records"
        )
        st.plotly_chart(fig_compare, use_container_width=True)

        comparison["Share (%)"] = (
            comparison["Deliveries"] / comparison_total * 100
        ).round(2)

        st.dataframe(
            comparison[["City", "Deliveries", "Share (%)"]],
            hide_index=True,
            use_container_width=True
        )

        st.download_button(
            "Download city comparison",
            data=comparison.to_csv(index=False).encode("utf-8"),
            file_name="city_comparison.csv",
            mime="text/csv"
        )

with analytics_tab2:
    ranked = df.sort_values("Deliveries", ascending=False).reset_index(drop=True)
    total_deliveries = df["Deliveries"].sum()
    average_deliveries = df["Deliveries"].mean()
    highest = ranked.iloc[0]
    lowest = ranked.iloc[-1]

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total", f"{total_deliveries:,.0f}")
    m2.metric("Average per city", f"{average_deliveries:,.0f}")
    m3.metric("Highest volume", str(highest["City"]))
    m4.metric("Lowest volume", str(lowest["City"]))

    st.subheader("Highest vs Lowest")
    difference = highest["Deliveries"] - lowest["Deliveries"]
    st.write(
        f"**{highest['City']}** has "
        f"{difference:,.0f} more delivery records than "
        f"**{lowest['City']}** in the current results."
    )

    st.subheader("Delivery Distribution")
    fig_dist = px.pie(
        df,
        names="City",
        values="Deliveries",
        hole=0.5,
        title="Each City's Share of Total Deliveries"
    )
    fig_dist.update_layout(template="plotly_white")
    st.plotly_chart(fig_dist, use_container_width=True)

    st.info(
        "These metrics describe aggregated delivery records. "
        "They do not represent delivery speed, delays or live tracking."
    )

with analytics_tab3:
    st.subheader("Search and sort results")

    search_city = st.text_input(
        "Search city name",
        placeholder="Type a city name..."
    )
    min_count = int(df["Deliveries"].min())
    max_count = int(df["Deliveries"].max())

    selected_range = st.slider(
        "Delivery count range",
        min_value=min_count,
        max_value=max_count,
        value=(min_count, max_count)
    )

    sort_order = st.selectbox(
        "Sort results",
        ["Highest to lowest", "Lowest to highest", "City name"]
    )

    explorer = df[
        df["Deliveries"].between(selected_range[0], selected_range[1])
    ].copy()

    if search_city.strip():
        explorer = explorer[
            explorer["City"].str.contains(
                search_city.strip(), case=False, na=False
            )
        ]

    if sort_order == "Highest to lowest":
        explorer = explorer.sort_values("Deliveries", ascending=False)
    elif sort_order == "Lowest to highest":
        explorer = explorer.sort_values("Deliveries", ascending=True)
    else:
        explorer = explorer.sort_values("City")

    st.write(f"Matching cities: **{len(explorer)}**")
    st.dataframe(explorer, hide_index=True, use_container_width=True)

    st.download_button(
        "Download explorer results",
        data=explorer.to_csv(index=False).encode("utf-8"),
        file_name="delivery_explorer.csv",
        mime="text/csv"
    )

