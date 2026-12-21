"""local Streamlit dashboard reading the 1,000 product documents from Cosmos DB.
if Cosmos DB is unavailable an exported Parquet copy is used.
"""

import os
from datetime import UTC, datetime

import pandas as pd
import plotly.express as px
import streamlit as st
from azure.core.exceptions import AzureError
from azure.cosmos import CosmosClient
from dotenv import load_dotenv

load_dotenv()


st.set_page_config(page_title="Consumer Electronics Satisfaction", layout="wide")

exported_copy = "data/serving/cosmos_products"  # made by serving_docs.py


@st.cache_resource  # one shared database client, reused on every rerun
def get_container():
    client = CosmosClient(
        os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"]
    )
    return client.get_database_client("salesdb").get_container_client("products")


@st.cache_data(ttl=60)  #  cache query result
def load_products():
    try:
        rows = get_container().query_items(
            #  only the fields the dashboard requires, uses less RUs than select *
            "SELECT c.product_id, c.category, c.brand, c.primary_metric, c.secondary_metric, "
            "c.target_label FROM c",
            enable_cross_partition_query=True,
        )
        df = pd.DataFrame(list(rows))
        source = "Azure Cosmos DB (salesdb / products)"
    except (AzureError, KeyError) as err:  # if Cosmos unreachable/deleted
        df = pd.read_parquet(exported_copy)
        source = f"local Parquet copy ({exported_copy}); Cosmos DB unavailable: {type(err).__name__}"
    retrieved_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
    return df, source, retrieved_at


# From Tutorial 10 clears the cache
if st.sidebar.button("Refresh data"):
    st.cache_data.clear()

df, source, retrieved_at = load_products()

st.title("Consumer Electronics: Customer Satisfaction")
st.caption(
    f"Source: {source} retrieved {retrieved_at} (cache 60 s) - {len(df):,} products - "
    "synthetic Kaggle dataset (El Kharoua, 2024)"
)

choice = st.sidebar.selectbox(
    "Product category", ["All categories", *sorted(df["category"].unique())]
)
view = df if choice == "All categories" else df[df["category"] == choice]


k1, k2, k3 = st.columns(3)
k1.metric("Products shown", f"{len(view):,}")
k2.metric("Mean satisfaction", f"{view['secondary_metric'].mean():.2f} / 5")
k3.metric("Mean price", f"${view['primary_metric'].mean():,.2f}")


st.subheader("Distribution of customer satisfaction")
dist = (
    view["secondary_metric"]
    .astype(int)
    .value_counts()
    .reindex(range(1, 6), fill_value=0)  #  show all even if  count is 0
    .rename_axis("rating")
    .reset_index(name="products")
)
fig = px.bar(
    dist,
    x="rating",
    y="products",
    template="plotly_white",
    labels={"rating": "Customer satisfaction", "products": "Number of products"},
)
st.plotly_chart(fig)


st.subheader("10 lowest-rated products")
st.caption(
    "Sorted by lowest satisfaction then highest price, "
    "because an unhappy customer with an expensive product is worse."
)
lowest = view.sort_values(
    ["secondary_metric", "primary_metric"], ascending=[True, False]
).head(10)
st.dataframe(
    lowest.rename(
        columns={
            "product_id": "Product ID",
            "category": "Category",
            "brand": "Brand",
            "primary_metric": "Price (USD)",
            "secondary_metric": "Satisfaction (1-5)",
            "target_label": "Purchase intent (1 = yes)",
        }
    ).round({"Price (USD)": 2}),
    hide_index=True,
)
