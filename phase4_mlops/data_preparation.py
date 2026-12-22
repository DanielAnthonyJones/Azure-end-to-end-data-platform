"""Make train/test CSVs for AutoML from the original Kaggle file"""

from pathlib import Path

import pandas as pd

RAW_PATH = "data/raw/consumer_electronics_sales_data.csv"
OUTPUT_DIR = Path("data/automl")
features = [
    "ProductCategory",
    "ProductBrand",
    "ProductPrice",
    "CustomerAge",
    "CustomerGender",
    "PurchaseFrequency",
    "CustomerSatisfaction",
]
target = "PurchaseIntent"
test_share = 0.2

df = pd.read_csv(RAW_PATH).sort_values("ProductID")
print("Number of rows:", len(df), "\nUnique ProductID:", df["ProductID"].nunique())


split = int(len(df) * (1 - test_share))
train, test = df.iloc[:split], df.iloc[split:]

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


train_rows = len(train)


train_intent_percentage = ((train[target] == 1).sum()) / len(train) * 100

train_min_id = train["ProductID"].min()
train_max_id = train["ProductID"].max()


print("\nTrain Dataset")
print(f"Total rows: {train_rows}")
print(f"PurchaseIntent = 1: {train_intent_percentage:.1f}%")
print(f"ProductID range: {train_min_id} - {train_max_id}")

train_columns = features + [target]
train.to_csv(OUTPUT_DIR / "train.csv", columns=train_columns, index=False)


test_rows = len(test)

test_intent_percentage = ((test[target] == 1).sum()) / len(test) * 100

test_min_id = test["ProductID"].min()
test_max_id = test["ProductID"].max()


print("\nTest Dataset")
print(f"Total rows: {test_rows}")
print(f"PurchaseIntent = 1: {test_intent_percentage:.1f}%")
print(f"ProductID range: {test_min_id} - {test_max_id}")

test_columns = features + [target]
test.to_csv(OUTPUT_DIR / "test.csv", columns=test_columns, index=False)
