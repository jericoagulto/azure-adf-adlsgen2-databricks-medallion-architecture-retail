# azure-databrick-medallion-architecture-retail

# End-to-End Retail Data Engineering Project
### Complete Implementation Guide, Configuration Steps, Troubleshooting, and Results

**Technology Stack:** Azure Data Factory, Azure Data Lake Storage Gen2, Azure SQL Database, Azure Databricks, Unity Catalog, Delta Lake, PySpark, Databricks SQL, and Power BI.

---

# 1. Project Overview

## Objective

Build an end-to-end retail data engineering pipeline that extracts data from multiple sources, stores it in a centralized data lake, transforms it using PySpark, and produces analytics-ready datasets for Power BI.

The project implements the Medallion Architecture:

- **Bronze:** Raw data ingestion.
- **Silver:** Data cleaning, standardization, and integration.
- **Gold:** Business-level aggregations and analytics.

The entire workflow is orchestrated using Azure Data Factory.

## Final Architecture

```text
                    DATA SOURCES
                         |
              +----------+----------+
              |                     |
          GitHub API          Azure SQL Database
          Customers           Products
                              Stores
                              Transactions
              |                     |
              +----------+----------+
                         |
                         v
                AZURE DATA FACTORY
                    Ingestion
                         |
                         v
                ADLS GEN2 STORAGE
                      BRONZE
                         |
                         v
                 AZURE DATABRICKS
                   PySpark ETL
                         |
                         v
                ADLS GEN2 STORAGE
                      SILVER
                         |
                         v
                 AZURE DATABRICKS
                  Aggregations
                         |
                         v
                ADLS GEN2 STORAGE
                       GOLD
                         |
                         v
                   UNITY CATALOG
                 External Delta Table
                         |
                         v
                  DATABRICKS SQL
                         |
                         v
                     POWER BI
                  Retail Dashboard
```

---

# 2. Azure Environment Setup

## Step 1: Create the Resource Group

In the Azure Portal:

1. Search for **Resource Groups**.
2. Click **Create**.
3. Select your Azure subscription.
4. Enter the resource group name.
5. Select the deployment region.
6. Review and create.

Created resource group:

`resourcegroup-retail`

## Step 2: Create the ADLS Gen2 Storage Account

1. Search for **Storage Accounts**.
2. Click **Create**.
3. Select the resource group.
4. Enter the storage account name.
5. Select the appropriate region.
6. Configure the storage account.
7. Under Advanced settings, enable **Hierarchical Namespace**.
8. Review and create.

Storage account:

`retailstorageph`

The hierarchical namespace is important because it enables ADLS Gen2 functionality.

## Step 3: Create the Storage Container

1. Open `retailstorageph`.
2. Navigate to **Data Storage → Containers**.
3. Click **+ Container**.
4. Enter the container name.
5. Create the container.

Container:

`retail`

## Step 4: Create Azure SQL Database

1. Search for **SQL Databases**.
2. Create a new database.
3. Configure the SQL Server.
4. Select the resource group and region.
5. Configure authentication and networking.
6. Deploy the database.

The database contains the relational retail datasets:

- Products
- Stores
- Transactions

## Step 5: Create Azure Data Factory

1. Search for **Data Factory**.
2. Click **Create**.
3. Select the resource group and region.
4. Provide the Data Factory name.
5. Review and create.
6. Open **Launch Studio**.

## Step 6: Create Azure Databricks

1. Search for **Azure Databricks**.
2. Click **Create**.
3. Select the resource group.
4. Enter the workspace name.
5. Configure the region and pricing tier.
6. Review and deploy.

Workspace:

`retail-dbrick-ws`

---

# 3. Unity Catalog and ADLS Gen2 Integration

This stage establishes secure access between Azure Databricks and ADLS Gen2.

Instead of using storage account keys or legacy DBFS mounts, we implemented Unity Catalog with Azure Managed Identity.

## Step 1: Create the Databricks Access Connector

In Azure Portal:

1. Search for **Access Connectors for Azure Databricks**.
2. Click **Create**.
3. Select `resourcegroup-retail`.
4. Enter the connector name.
5. Select the appropriate region.
6. Create the Access Connector.

Name:

`retail-db-accessconnector`

The Access Connector provides the managed identity used by Databricks to access Azure Storage.

## Step 2: Assign Azure IAM Permissions

1. Open the `retailstorageph` storage account.
2. Navigate to **Access Control (IAM)**.
3. Select **Add → Add role assignment**.
4. Search for the required storage role.
5. Select the managed identity associated with the Access Connector.
6. Assign the role.

Roles assigned during troubleshooting:

- Storage Blob Data Contributor
- Storage Queue Data Contributor
- Storage Account Contributor

These permissions were configured during the setup process. They should be reviewed later to ensure least-privilege access.

## Step 3: Configure the Unity Catalog Metastore

In Azure Databricks:

1. Open the Databricks workspace.
2. Access the Unity Catalog/metastore administration interface.
3. Create or configure the metastore.
4. Select the appropriate region.
5. Assign the metastore to the workspace.

Metastore:

`metastore_azure_southeastasia`

## Step 4: Create the Storage Credential

In Databricks Catalog Explorer:

1. Navigate to **External Data** or the Storage Credentials section.
2. Select **Create Credential**.
3. Enter the credential name.
4. Choose Azure Managed Identity.
5. Select or provide the Access Connector information.
6. Save the credential.

Credential:

`retail_adls_credential`

## Step 5: Create the External Location

1. Navigate to **External Locations**.
2. Click **Create External Location**.
3. Enter the external location name.
4. Provide the ADLS Gen2 URL.
5. Select the Storage Credential.
6. Validate the connection.
7. Create the external location.

External Location:

`retail_adls_location`

Storage URL:

```text
abfss://retail@retailstorageph.dfs.core.windows.net/
```

The `abfss://` protocol provides secure access to ADLS Gen2.

## Step 6: Create the Catalog and Schema

Create the catalog:

`retail_dbrick_ws`

Create or use the schema:

`default`

Final Unity Catalog namespace:

```text
retail_dbrick_ws.default
```

## Unity Catalog Problems and Troubleshooting

### Problem 1: ADLS access validation failed

**What we checked and did:**

1. Opened the Access Connector in Azure.
2. Verified the managed identity.
3. Opened the storage account's IAM settings.
4. Assigned the necessary storage permissions.
5. Returned to Databricks.
6. Retested the Storage Credential and External Location.

**Result:** Access validation succeeded.

### Problem 2: Microsoft.EventGrid was not registered

During File Events configuration, the setup required the EventGrid resource provider.

**Steps performed:**

1. Opened the Azure subscription.
2. Navigated to Resource Providers.
3. Searched for `Microsoft.EventGrid`.
4. Found that the provider was not registered.
5. Selected Register.
6. Waited for registration to complete.

**Result:** EventGrid became available.

### Problem 3: Event subscription permission error

The File Events configuration required additional permissions.

**Steps performed:**

1. Opened `resourcegroup-retail`.
2. Navigated to Access Control (IAM).
3. Added a role assignment.
4. Searched for `EventGrid EventSubscription Contributor`.
5. Assigned the role at resource group scope.
6. Retried the File Events configuration.

**Result:** The EventGrid-related configuration proceeded successfully.

### Final validation

The External Location successfully passed:

- Read
- List
- Write
- Delete
- Path Exists
- Hierarchical Namespace validation

This confirmed that Databricks could access the ADLS Gen2 container.

---

# 4. ADLS Gen2 Folder Structure

After configuring the storage account and Unity Catalog, we established the Medallion folder structure.

```text
retail/
│
├── bronze/
│   ├── customer/
│   │   └── customer.json
│   │
│   ├── product/
│   │   └── dbo.products.parquet
│   │
│   ├── store/
│   │   └── dbo.stores.parquet
│   │
│   └── transaction/
│       └── dbo.transactions.parquet
│
├── silver/
│   └── retail_silver_cleaned/
│
└── gold/
    └── retail_gold_sales_summary/
```

### Important Details

| Layer | Storage Format | Purpose |
|---|---|---|
| Bronze | JSON and Parquet | Raw ingested datasets |
| Silver | Delta Lake | Cleaned and integrated data |
| Gold | Delta Lake | Aggregated business data |

The Bronze layer preserves the ingested source data, while Silver and Gold contain the transformed Delta datasets.

---

# 5. Azure Data Factory — Data Ingestion

## Step 1: Configure the Source Connections

In Azure Data Factory Studio:

1. Open the **Manage** tab.
2. Navigate to **Linked Services**.
3. Create the required connections for the source systems.
4. Configure the GitHub API connection.
5. Configure the Azure SQL Database connection.
6. Test the connections.

The source datasets were:

| Dataset | Source | Format |
|---|---|---|
| Customers | GitHub API | JSON |
| Products | Azure SQL Database | SQL |
| Stores | Azure SQL Database | SQL |
| Transactions | Azure SQL Database | SQL |

## Step 2: Configure ADLS Gen2 as the Sink

1. Create or select the ADLS Gen2 linked service.
2. Configure authentication.
3. Test the connection.
4. Create the required datasets.
5. Configure the output paths.

## Step 3: Build the Ingestion Pipeline

Created:

`ingestion`

Configured the activities to extract the source datasets and write them into their respective Bronze folders.

## Step 4: Execute and Validate

1. Click Debug.
2. Monitor the activity execution.
3. Check the output in the ADLS Gen2 container.
4. Confirm that all four datasets were ingested.

### Ingestion Results

| Dataset | Output | Format |
|---|---|---|
| Customers | `bronze/customer/customer.json` | JSON |
| Products | `bronze/product/dbo.products.parquet` | Parquet |
| Stores | `bronze/store/dbo.stores.parquet` | Parquet |
| Transactions | `bronze/transaction/dbo.transactions.parquet` | Parquet |

## Problems and What We Did

### Problem 1: Unwanted GitHub folder structure

The initial API ingestion created additional folders from the repository structure.

**Actions:**

1. Inspected the generated folders in ADLS.
2. Identified the extra folder levels.
3. Adjusted the ADF sink output configuration.
4. Flattened the destination structure.

**Result:** The customer JSON file was stored directly under `bronze/customer/`.

### Problem 2: Different source formats

The customer API returned JSON, while the SQL datasets were stored as Parquet.

**Actions:**

1. Configured the appropriate source formats.
2. Configured the corresponding sink formats.
3. Validated each output file in ADLS.

**Result:** All four datasets were available in the Bronze layer.

---

# 6. Azure Databricks — Bronze Data Ingestion

## Step 1: Open the Databricks Workspace

1. Open `retail-dbrick-ws`.
2. Launch the Databricks workspace.
3. Navigate to Workspace.
4. Create a Python notebook.
5. Attach or select the available Serverless compute.

## Step 2: Define the Bronze Base Path

```python
base_path = (
    "abfss://retail@retailstorageph.dfs.core.windows.net/bronze/"
)
```

Because the External Location and Storage Credential were configured, the notebook could access the ADLS paths.

## Step 3: Import and Read the Datasets

```python
df_customers = spark.read \
    .option("multiLine", "true") \
    .json(base_path + "customer/customer.json")

df_products = spark.read.parquet(
    base_path + "product/dbo.products.parquet"
)

df_stores = spark.read.parquet(
    base_path + "store/dbo.stores.parquet"
)

df_transactions = spark.read.parquet(
    base_path + "transaction/dbo.transactions.parquet"
)
```

## Step 4: Validate the Data

Check record counts:

```python
print("Customers:", df_customers.count())
print("Products:", df_products.count())
print("Stores:", df_stores.count())
print("Transactions:", df_transactions.count())
```

### Validated Results

| Dataset | Records |
|---|---:|
| Customers | 50 |
| Products | 10 |
| Stores | 5 |
| Transactions | 30 |

## Problems and What We Did

### Problem 1: Customer JSON returned corrupt records

**Cause:** The JSON file contained multiline data.

**Troubleshooting:**

1. Read the JSON file.
2. Inspected the DataFrame output.
3. Observed corrupt records.
4. Reviewed the source JSON structure.
5. Enabled multiline reading.

**Code correction:**

```python
.option("multiLine", "true")
```

**Result:** Successfully loaded 50 customer records.

### Problem 2: Undefined `customer_file` variable

The initial notebook referenced an undefined variable.

**Correction:**

```python
base_path + "customer/customer.json"
```

**Result:** Spark successfully located the customer file.

---

# 7. Azure Databricks — Silver Transformation

## Step 1: Import Required PySpark Functions

```python
from pyspark.sql.functions import (
    col,
    to_date,
    sum,
    countDistinct,
    avg,
    round,
    date_format
)
```

## Step 2: Clean Customer Data

Selected the required customer fields and standardized the data types.

```python
df_customers_silver = df_customers.select(
    col("customer_id").cast("int"),
    col("first_name"),
    col("last_name"),
    col("email"),
    col("phone"),
    col("city"),
    to_date(col("registration_date")).alias("registration_date")
).dropDuplicates(["customer_id"])
```

The `dropDuplicates()` operation ensures that each customer ID appears only once in the cleaned customer dataset.

## Step 3: Clean Product Data

```python
df_products_silver = df_products.select(
    col("product_id").cast("int"),
    col("product_name"),
    col("category"),
    col("price").cast("double")
)
```

## Step 4: Clean Store Data

```python
df_stores_silver = df_stores.select(
    col("store_id").cast("int"),
    col("store_name"),
    col("location")
)
```

## Step 5: Clean Transaction Data

```python
df_transactions_silver = df_transactions.select(
    col("transaction_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("store_id").cast("int"),
    col("quantity").cast("int"),
    col("transaction_date").cast("date")
)
```

## Step 6: Join the Datasets

Joined the four datasets using their corresponding keys.

```python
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
```

The resulting Silver dataset contains transaction details enriched with customer, product, and store information.

## Step 7: Write Silver as Delta Lake

```python
silver_path = (
    "abfss://retail@retailstorageph.dfs.core.windows.net/"
    "silver/retail_silver_cleaned/"
)

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(silver_path)
```

## Step 8: Read the Silver Delta Dataset

```python
silver_df = spark.read \
    .format("delta") \
    .load(silver_path)
```

### Silver Validation

Expected record count:

**30 records**

## Problems and What We Did

### Problem 1: Data type inconsistencies

**Actions:**

- Used `cast("int")` for IDs and quantities.
- Used `cast("double")` for prices.
- Used `to_date()` for registration dates.
- Converted transaction dates to the date data type.

**Result:** Standardized columns for reliable joins and calculations.

### Problem 2: Duplicate customer IDs

**Actions:**

Applied:

```python
.dropDuplicates(["customer_id"])
```

before joining the customer dataset to transactions.

**Result:** Prevented duplicate customer records from multiplying matching transaction rows.

### Problem 3: Understanding Delta overwrite

We questioned whether overwrite mode would completely replace existing Gold and Silver datasets.

**What we established:**

- Delta Lake stores data in Parquet files.
- The `_delta_log` directory maintains transaction history and table state.
- Multiple Parquet files are normal.
- Delta overwrite updates the active table snapshot.
- Old files should not be manually deleted.

---

# 8. Azure Databricks — Gold Transformation

## Step 1: Create the Sales Month Column

```python
gold_df = silver_df.withColumn(
    "sales_month",
    date_format("transaction_date", "yyyy-MM")
)
```

This creates a month identifier such as `2024-07`.

## Step 2: Group the Data

Group by:

- sales_month
- product_id
- product_name
- category
- store_id
- store_name
- location

## Step 3: Calculate the Aggregations

```python
gold_df = gold_df.groupBy(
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
```

## Step 4: Write Gold as Delta Lake

```python
gold_path = (
    "abfss://retail@retailstorageph.dfs.core.windows.net/"
    "gold/retail_gold_sales_summary/"
)

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_path)
```

### Gold Results

The aggregation produced:

**28 records**

The output contains monthly product-store sales summaries.

## Step 5: Register the Gold External Table

Executed:

```sql
CREATE TABLE IF NOT EXISTS
retail_dbrick_ws.default.retail_gold_sales_summary
USING DELTA
LOCATION
'abfss://retail@retailstorageph.dfs.core.windows.net/gold/retail_gold_sales_summary/'
```

This registers the existing Delta dataset in Unity Catalog.

### Important distinction

The Gold Delta files remain physically stored in ADLS Gen2.

Unity Catalog stores the table metadata and governs access to the external table.

### Problems and What We Did

**Problem 1: Multiple Parquet files**

Reviewed Delta Lake's storage structure and confirmed that multiple Parquet files are expected.

**Problem 2: External table registration**

Registered the existing Gold Delta location using `CREATE TABLE IF NOT EXISTS`.

This allows the table to remain registered when the notebook runs again.

Note that `IF NOT EXISTS` does not automatically update an existing table's schema if the schema changes.

---

# 9. Databricks SQL and Power BI Integration

## Step 1: Configure Databricks SQL Warehouse

1. Open the Databricks workspace.
2. Navigate to SQL Warehouses.
3. Create or open the SQL Warehouse.
4. Use the warehouse named `retail-gold-warehouse`.
5. Obtain the Server Hostname.
6. Obtain the HTTP Path.

## Step 2: Generate a Personal Access Token

1. Open Databricks user settings.
2. Navigate to Developer or Access Tokens.
3. Generate a Personal Access Token.
4. Copy the token securely.

## Step 3: Connect Power BI Desktop

1. Open Power BI Desktop.
2. Select Get Data.
3. Search for Azure Databricks.
4. Enter the Server Hostname.
5. Enter the HTTP Path.
6. Authenticate using the Personal Access Token.
7. Select the Unity Catalog Gold table.

Loaded table:

`retail_gold_sales_summary`

## Step 4: Create DAX Measures

**Total Revenue**

```dax
Total Revenue =
SUM(retail_gold_sales_summary[total_sales_amount])
```

**Total Quantity Sold**

```dax
Total Quantity Sold =
SUM(retail_gold_sales_summary[total_quantity_sold])
```

**Total Transactions**

```dax
Total Transactions =
SUM(retail_gold_sales_summary[number_of_transactions])
```

**Average Transaction Value**

```dax
Average Transaction Value =
DIVIDE(
    [Total Revenue],
    [Total Transactions],
    0
)
```

## Step 5: Build the Dashboard

Created:

- Total Revenue KPI
- Total Quantity Sold KPI
- Total Transactions KPI
- Average Transaction Value KPI
- Monthly Revenue Trend
- Revenue by Product
- Revenue by Store
- Revenue by Category
- Month, Store, and Category slicers

## Step 6: Validate the Dashboard

Compared Power BI measures with Databricks SQL aggregation results.

**Result:** The KPI values matched.

This confirmed that the Gold dataset was correctly exposed to Power BI.

---

# 10. Azure Data Factory — Databricks Job Integration

This was the final major integration challenge.

## Step 1: Create the Databricks Linked Service

In ADF Studio:

1. Open **Manage**.
2. Select **Linked Services**.
3. Click **New**.
4. Expand **Compute**.
5. Select **Azure Databricks**.
6. Enter the linked service name.
7. Select the Databricks workspace.
8. Configure authentication.
9. Select Access Token.
10. Provide the Databricks Personal Access Token.
11. Test the connection.
12. Save.

Linked Service:

`LS_AzureDatabricks_Retail`

The connection test succeeded.

## Step 2: Initial Pipeline Configuration

Opened the ADF Author interface.

Created:

`PL_Retail_End_to_End`

Added an Execute Pipeline activity and selected:

`ingestion`

Enabled **Wait on completion**.

Then added a Databricks Notebook activity and connected it after ingestion using a Success dependency.

Initial design:

```text
Execute Pipeline (ingestion)
             |
             v
Databricks Notebook
```

## Step 3: Run Debug

Executed the master pipeline using Debug.

The ingestion activity completed, but the Notebook activity failed.

### Error encountered

```text
Error Code: 3201

Only serverless compute is supported in the workspace.
```

## Step 4: Troubleshoot the Compute Issue

We reviewed the linked service and activity configuration.

The linked service was configured for a traditional New Job Cluster, but the workspace supported Serverless compute.

The standard Notebook activity configuration was incompatible with the available compute setup.

## Step 5: Create a Databricks Job

Returned to Azure Databricks.

1. Opened the workspace.
2. Navigated to **Jobs & Pipelines**.
3. Clicked **Create Job**.
4. Entered the job name.
5. Added a task.
6. Selected Notebook as the task type.
7. Selected the existing Silver and Gold transformation notebook.
8. Selected Serverless compute.
9. Saved the job.

Job name:

`Retail_Silver_Gold_Job`

## Step 6: Manually Test the Databricks Job

Before connecting it to ADF, we tested the job manually.

Execution details:

| Property | Value |
|---|---|
| Run method | Manual |
| Duration | 33 seconds |
| Status | Succeeded |

This confirmed that the notebook could run successfully on Serverless compute.

## Step 7: Configure the ADF Job Activity

Returned to ADF Studio.

1. Opened `PL_Retail_End_to_End`.
2. Added the Databricks Job activity.
3. Opened its Settings tab.
4. Configured the Databricks connection.
5. Selected the existing `Retail_Silver_Gold_Job`.

## Step 8: Replace the Old Notebook Activity

1. Selected the old Databricks Notebook activity.
2. Deleted it.
3. Connected the Execute Pipeline activity to the new Job activity.
4. Used the green Success dependency.

Final pipeline:

```text
PL_Retail_End_to_End
          |
          v
Execute Pipeline
    (ingestion)
          |
          | Success
          v
Databricks Job
(Retail_Silver_Gold_Job)
          |
          v
Silver → Gold
```

## Step 9: Publish and Execute

1. Clicked Publish all.
2. Confirmed the pending changes.
3. Waited for successful publishing.
4. Opened the master pipeline.
5. Clicked Debug.
6. Monitored the Output tab.

**Result: The end-to-end pipeline executed successfully.**

---

# 11. Final Data Validation

| Dataset / Component | Expected Result |
|---|---:|
| Bronze Customers | 50 |
| Bronze Products | 10 |
| Bronze Stores | 5 |
| Bronze Transactions | 30 |
| Silver | 30 |
| Gold | 28 |

Additional validation:

| Component | Result |
|---|---|
| Unity Catalog External Location | Validated |
| Gold External Table | Registered |
| Databricks Serverless Job | Succeeded |
| ADF Master Pipeline | Succeeded |
| Power BI Connection | Successful |
| Power BI KPI Validation | Matched Databricks SQL |

---

# 12. Final Azure Resources and Configuration Reference

| Component | Name |
|---|---|
| Resource Group | `resourcegroup-retail` |
| Storage Account | `retailstorageph` |
| Storage Container | `retail` |
| Databricks Workspace | `retail-dbrick-ws` |
| Access Connector | `retail-db-accessconnector` |
| Unity Catalog Metastore | `metastore_azure_southeastasia` |
| Storage Credential | `retail_adls_credential` |
| External Location | `retail_adls_location` |
| Catalog | `retail_dbrick_ws` |
| Schema | `default` |
| Gold Table | `retail_dbrick_ws.default.retail_gold_sales_summary` |
| ADF Ingestion Pipeline | `ingestion` |
| ADF Master Pipeline | `PL_Retail_End_to_End` |
| Databricks Linked Service | `LS_AzureDatabricks_Retail` |
| Databricks Job | `Retail_Silver_Gold_Job` |
| SQL Warehouse | `retail-gold-warehouse` |

---

# 13. Remaining Improvements

These are future enhancements and have not yet been implemented.

| Priority | Improvement | Purpose |
|---|---|---|
| High | Schedule Trigger | Run the pipeline automatically |
| High | Incremental Loading | Process only new or changed records |
| High | Data Quality Checks | Validate nulls, duplicates, and invalid records |
| Medium | Pipeline Monitoring | Track execution status and duration |
| Medium | Failure Notifications | Alert when activities fail |
| Medium | Logging | Maintain execution history |
| Medium | Cost Optimization | Monitor Azure and Databricks costs |
| Medium | GitHub Documentation | Publish architecture, implementation, and screenshots |

---

# 14. Final Project Outcome

Successfully developed an end-to-end retail data engineering pipeline using Microsoft Azure.

The implementation demonstrates:

1. Data extraction from REST API and relational database sources.
2. Cloud data ingestion using Azure Data Factory.
3. Centralized storage using ADLS Gen2.
4. Secure cloud storage authentication using Azure Managed Identity.
5. Data governance using Unity Catalog.
6. Distributed data transformation using PySpark.
7. Medallion Architecture implementation.
8. Delta Lake storage and external table registration.
9. Serverless Databricks Job execution.
10. End-to-end orchestration using Azure Data Factory.
11. Business intelligence integration using Power BI.

**Final achievement:** Successfully executed the complete Bronze-to-Silver-to-Gold data pipeline through Azure Data Factory and connected the curated Gold dataset to an interactive Power BI dashboard.
