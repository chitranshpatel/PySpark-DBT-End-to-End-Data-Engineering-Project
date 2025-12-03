# Databricks notebook source
# MAGIC %md
# MAGIC ### **SPARK STREAMING**

# COMMAND ----------

entities = ['customers', 'trips', 'locations', 'payments', 'vehicles', 'drivers']

# COMMAND ----------

 for entity in entities:
     
        df_batch = spark.read.format("csv")\
            .option("header", True)\
            .option("inferSchema", True)\
            .load(f"/Volumes/pysparkdbt/source/source_data/{entity}/")

        schema_entity = df_batch.schema

        df = spark.readStream.format("csv")\
            .option("header", True)\
            .schema(schema_entity)\
            .load(f"/Volumes/pysparkdbt/source/source_data/{entity}/")

        df.writeStream.format("delta")\
            .outputMode("append")\
            .option(f"checkpointLocation", "/Volumes/pysparkdbt/bronze/checkpoint_bronze/{entity}")\
            .trigger(once = True)\
            .toTable(f"pysparkdbt.bronze.{entity}")

# COMMAND ----------

spark.streams.active


# COMMAND ----------

entity = "trips"
base_path = f"/Volumes/pysparkdbt/source/source_data/{entity}"

df_batch = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .load(base_path)
)

schema_entity = df_batch.schema

df = (
    spark.readStream.format("csv")
    .option("header", True)
    .schema(schema_entity)
    .load(base_path)
)

(
    df.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"/Volumes/pysparkdbt/bronze/checkpoint_bronze/{entity}")  # <- NEW folder
    .trigger(once=True)
    .toTable(f"pysparkdbt.bronze.{entity}")
)


# COMMAND ----------

entities = ["customers", "trips", "locations", "payments", "vehicles", "drivers"]

for e in entities:
    dbutils.fs.rm(f"/Volumes/pysparkdbt/bronze/checkpoint/{e}", recurse=True)


# COMMAND ----------

entities = ["customers", "trips", "locations", "payments", "vehicles", "drivers"]

for entity in entities:
    base_path = f"/Volumes/pysparkdbt/source/source_data/{entity}"
    checkpoint_path = f"/Volumes/pysparkdbt/bronze/checkpoint/{entity}"

    df_batch = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(base_path)
    )

    schema_entity = df_batch.schema

    df = (
        spark.readStream.format("csv")
        .option("header", True)
        .schema(schema_entity)
        .load(base_path)
    )

    (
        df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(once=True)
        .toTable(f"pysparkdbt.bronze.{entity}")
    )
