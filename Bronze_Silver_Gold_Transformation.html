# ============================================================
# RETAIL DATA PIPELINE
# Bronze -> Silver -> Gold
# Azure Databricks + ADLS Gen2 + Unity Catalog
# ============================================================


# ============================================================
# 1. LOAD BRONZE DATA
# ============================================================

base_path = "abfss://retail@retailstorageph.dfs.core.windows.net/bronze/"

# Customers - JSON
df_customers = spark.read \
    .option("multiLine", "true") \
    .json(base_path + "customer/customer.json")

# Products - Parquet
df_products = spark.read.parquet(
    base_path + "product/dbo.products.parquet"
)

# Stores - Parquet
df_stores = spark.read.parquet(
    base_path + "store/dbo.stores.parquet"
)

# Transactions - Parquet
df_transactions = spark.read.parquet(
    base_path + "transaction/dbo.transactions.parquet"
)


# ============================================================
# 2. SILVER LAYER - CLEAN AND TRANSFORM
# ============================================================

from pyspark.sql.functions import (
    col,
    to_date,
    sum,
    countDistinct,
    avg,
    round,
    date_format
)


# Clean Customers
df_customers_silver = df_customers.select(
    col("customer_id").cast("int"),
    col("first_name"),
    col("last_name"),
    col("email"),
    col("phone"),
    col("city"),
    to_date(col("registration_date")).alias("registration_date")
).dropDuplicates(["customer_id"])


# Clean Products
df_products_silver = df_products.select(
    col("product_id").cast("int"),
    col("product_name"),
    col("category"),
    col("price").cast("double")
)


# Clean Stores
df_stores_silver = df_stores.select(
    col("store_id").cast("int"),
    col("store_name"),
    col("location")
)


# Clean Transactions
df_transactions_silver = df_transactions.select(
    col("transaction_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("store_id").cast("int"),
    col("quantity").cast("int"),
    col("transaction_date").cast("date")
)


# ============================================================
# 3. SILVER LAYER - JOIN DATASETS
# ============================================================

df_silver = (
    df_transactions_silver
    .join(df_customers_silver, "customer_id", "inner")
    .join(df_products_silver, "product_id", "inner")
    .join(df_stores_silver, "store_id", "inner")
    .withColumn(
        "total_amount",
        col("quantity") * col("price")
    )
)


# ============================================================
# 4. SAVE SILVER DELTA DATASET
# ============================================================

silver_path = (
    "abfss://retail@retailstorageph.dfs.core.windows.net/"
    "silver/retail_silver_cleaned/"
)

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(silver_path)

print("Silver dataset successfully updated!")


# ============================================================
# 5. LOAD SILVER DELTA DATA
# ============================================================

silver_df = spark.read \
    .format("delta") \
    .load(silver_path)


# ============================================================
# 6. GOLD LAYER - MONTHLY SALES AGGREGATION
# ============================================================

gold_df = silver_df.withColumn(
    "sales_month",
    date_format("transaction_date", "yyyy-MM")
).groupBy(
    "sales_month",
    "product_id",
    "product_name",
    "category",
    "store_id",
    "store_name",
    "location"
).agg(
    sum("quantity").alias("total_quantity_sold"),
    round(sum("total_amount"), 2).alias("total_sales_amount"),
    countDistinct("transaction_id").alias("number_of_transactions"),
    round(avg("total_amount"), 2).alias("average_transaction_value")
)


# ============================================================
# 7. SAVE GOLD DELTA DATASET
# ============================================================

gold_path = (
    "abfss://retail@retailstorageph.dfs.core.windows.net/"
    "gold/retail_gold_sales_summary/"
)

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_path)

print("Gold dataset successfully updated!")


# ============================================================
# 8. REGISTER GOLD TABLE IN UNITY CATALOG
# ============================================================

spark.sql("""
CREATE TABLE IF NOT EXISTS retail_dbrick_ws.default.retail_gold_sales_summary
USING DELTA
LOCATION 'abfss://retail@retailstorageph.dfs.core.windows.net/gold/retail_gold_sales_summary/'
""")

print("Gold table is ready!")
