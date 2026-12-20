"""RU cost of (a) a point read, (b) a projected single-partition query, (c) a cross-partition query."""

import os

from azure.cosmos import CosmosClient
from dotenv import load_dotenv

load_dotenv()
cosmos = CosmosClient(
    os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"]
)
products = cosmos.get_database_client("salesdb").get_container_client("products")

EXAMPLE_ID = "r-5874"
EXAMPLE_PRODUCT = "5874"


def charge():
    # the SDK's reported request charge for the last call
    return float(
        products.client_connection.last_response_headers["x-ms-request-charge"]
    )


def query_charge(query, **options):
    rows, ru = 0, 0.0
    for page in products.query_items(query, **options).by_page():
        rows += len(list(page))
        ru += charge()
    return rows, ru


# (a)
products.read_item(item=EXAMPLE_ID, partition_key=EXAMPLE_PRODUCT)
point = (1, charge())

# (b)
single = query_charge(
    "SELECT c.product_id, c.category, c.primary_metric, c.secondary_metric FROM c WHERE c.product_id = @pid",
    parameters=[{"name": "@pid", "value": EXAMPLE_PRODUCT}],
    partition_key=EXAMPLE_PRODUCT,
)

# (c)
cross = query_charge(
    "SELECT c.id, c.category, c.secondary_metric FROM c WHERE c.secondary_metric <= 2",
    enable_cross_partition_query=True,
)

print(f"{'Operation':<46}{'Rows':>6}{'RU':>8}")
for name, (rows, ru) in [
    ("(a) point read (id + product_id)", point),
    ("(b) projected single-partition query", single),
    ("(c) cross-partition query, satisfaction <= 2", cross),
]:
    print(f"{name:<46}{rows:>6}{ru:>8.2f}")
