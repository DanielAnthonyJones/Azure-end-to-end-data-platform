"""upsert the 1,000 selected Silver documents into Cosmos DB."""

import json
import os

import pandas as pd
from azure.cosmos import CosmosClient, PartitionKey

# CosmosHttpResponseError was a Claude suggestion, chat link in generative AI declaration
# Was causing my pre-commit to fail so it was added
from azure.cosmos.exceptions import CosmosHttpResponseError
from dotenv import load_dotenv

load_dotenv()


cosmos = CosmosClient(
    os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"]
)

database = cosmos.create_database_if_not_exists("salesdb")
products = database.create_container_if_not_exists(
    id="products",
    partition_key=PartitionKey(path="/product_id"),
)

# turn pandas numbers into plain Python
docs = json.loads(
    pd.read_parquet("data/serving/cosmos_products").to_json(orient="records")
)

inserted = skipped = 0
total_ru = 0.0  # SDK's reported request charge
for doc in docs:
    try:
        products.upsert_item(doc)
        inserted += 1
        total_ru += float(
            products.client_connection.last_response_headers["x-ms-request-charge"]
        )
    except CosmosHttpResponseError as error:  # an error reply from Cosmos DB
        skipped += 1
        if skipped <= 10:
            print("Document", doc["id"], "failed:", error)

print(f"{inserted} documents upserted and {skipped} skipped")
print(
    f"Total RU: {total_ru:.1f}\nAverage RU per upsert: {total_ru / max(inserted, 1):.2f}"
)

stored = next(
    iter(
        products.query_items(
            "SELECT VALUE COUNT(1) FROM c", enable_cross_partition_query=True
        )
    )
)

print("Documents now in container:", stored)
