# 🚀 End-to-End Data Engineering Pipeline  
## *Spark → Medallion Architecture → dbt Star Schema*

<img width="2688" height="1600" alt="spark-dbt" src="https://github.com/user-attachments/assets/ced3880f-041b-4e58-8987-ddb48cf06e91" />




This project delivers a complete **modern data engineering pipeline**, starting from raw streaming data and ending with a fully modelled **star schema** in the warehouse using dbt.  
It follows the Medallion Architecture (Bronze → Silver → Gold) and showcases advanced engineering practices.

---

# 📌 Project Overview

This project demonstrates:

- **Spark Structured Streaming** for incremental ingestion  
- **PySpark + Python OOP classes** for modular transformation code  
- **Databricks** as the compute platform  
- **Silver transformations** built using reusable Python class patterns  
- **dbt** for dimensional modeling and fact table creation  
- **Snapshots, incremental models, upserts, and SCD Type-2**  
- **Jinja templating + YAML metadata-driven modelling**  
- A complete **star schema** built in the Gold layer  

---

# 🛠️ Tech Stack

### Processing & Compute  
- Apache Spark (Structured Streaming)  
- PySpark + Python (classes, loops, arrays)  
- Databricks notebooks & jobs  

### Warehouse & Modeling  
- dbt Core  
- Jinja templating  
- YAML model configuration  
- SCD, incremental models, snapshots  

### Storage  
- Data Lake (Bronze / Silver / Gold folders)

---

# 🏗️ Architecture Summary

### **1️⃣ Data Lake – Source Layer**
All raw streaming CSV files land in the Data Lake.  
Spark Structured Streaming reads them incrementally.

### **2️⃣ Bronze Layer – Raw Ingestion**
- Spark Structured Streaming loads data into Bronze incrementally  
- Pure Python + PySpark (loops, arrays, OOP classes)  
- Runs on Databricks  

### **3️⃣ Silver Layer – Curated Data**
- Python classes handle transformations (modular codebase)  
- Cleansing, standardization, enrichment  

### **4️⃣ Gold Layer – dbt Star Schema**
- dbt creates dimensional + fact tables  
- Incremental models, snapshots, SCD Type-2  
- Jinja & YAML-driven configurations  

---

# 🥉 Bronze → 🥈 Silver Transformation Flow (Spark)

Using Python class-based PySpark code:

- Reusable transformers  
- Dynamic schema handling  
- Partition-aware writes  
- Cleaned datasets ready for dbt  

---

# 🧱 dbt Modeling – Dimensional Layer

Below are the images showing how each Silver table becomes a Dimensional table using dbt **snapshots + incremental logic**.

### 🟦 **Dimensional Models (dbt Snapshots)**

<img width="579" height="627" alt="Screenshot 2025-12-03 at 2 10 38 PM" src="https://github.com/user-attachments/assets/b9cca6f6-3a72-4226-bd2c-c1d9602f9f79" />


Each Silver table is transformed into a historized snapshot dimension:

| Silver Source | dbt Snapshot | Output |
|---------------|-------------|--------|
| source_silver.customer | DimCustomers | SCD2 Snapshot |
| source_silver.driver | DimDrivers | SCD2 Snapshot |
| source_silver.location | DimLocations | SCD2 Snapshot |
| source_silver.payment | DimPayments | SCD2 Snapshot |
| source_silver.vehicle | DimVehicles | SCD2 Snapshot |

---

# ⭐ Fact Table Lineage (dbt)

### **Bronze Trips → Modeled Trips → FactTrips**

<img width="762" height="313" alt="Screenshot 2025-12-03 at 2 10 54 PM" src="https://github.com/user-attachments/assets/bc36f9c0-6846-46f6-b9d1-f7b935683f48" />


Flow:
1. `source_bronze.trips`  
2. dbt model: `trips` (cleaned, conformed)  
3. dbt snapshot/incremental: `FactTrips`  

This proves full fact table engineering using dbt.

---

# 🔧 dbt Macro Example (Used for Schema Naming)

This macro shows how custom schema logic is dynamically applied across dbt environments using Jinja templating.

<img width="447" height="306" alt="Screenshot 2025-12-03 at 2 11 26 PM" src="https://github.com/user-attachments/assets/432611c7-3f39-4f71-b88c-246ae327d7ae" />

## ⭐ Gold Layer – Star Schema (dbt)

The final warehouse schema includes:

### **Dimensions**
- `DimCustomers`
- `DimDrivers`
- `DimLocations`
- `DimPayments`
- `DimVehicles`

### **Fact Table**
- `FactTrips`

### **Built Using**
- Snapshots (SCD Type 2)
- Incremental dbt models
- Merge/upsert logic
- YAML configurations
- Jinja templating + loops  
- Environment-aware macros

---

## 🎯 Key Features Implemented

| Feature | Status |
|--------|--------|
| Incremental Spark ingestion | ✅ |
| Structured Streaming | ✅ |
| Modular PySpark classes | ✅ |
| Silver transformation framework | ✅ |
| dbt dimensional modeling | ✅ |
| dbt snapshots (SCD2) | ✅ |
| dbt incremental fact tables | ✅ |
| Jinja macro + YAML configs | ✅ |
| Fully documented lineage | ✅ |
| Star schema output | ✅ |

---

## 📬 Contact

If you'd like to explore the code or learn more:

**Chitransh Patel**  
Melbourne, Australia  

---


