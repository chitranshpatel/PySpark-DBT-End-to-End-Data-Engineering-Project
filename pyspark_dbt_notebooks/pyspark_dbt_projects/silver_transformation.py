# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from delta.tables import DeltaTable


# COMMAND ----------

class transformations:

    def dedup(self,df:DataFrame, dedup_cols:List, cdc:str):

        df = df.withColumn("dedupKey", concat(*dedup_cols))
        df = df.withColumn("dedupcounts",row_number()\
                            .over(Window.partitionBy("dedupKey").orderBy(desc(cdc))))
        df = df.filter(col('dedupCounts')==1)
        df = df.drop("dedupKey","dedupcounts")
        return df
    
    def process_timestamp(self,df):
        df = df.withColumn("process_timestamp", current_timestamp())
        return df
    
    def upsert(self,df,key_cols,table,cdc):
        merge_condistion = "AND" .join([f"src.{i} = trg.{i}" for i in key_cols])
        dlt_obj = DeltaTable.forName(spark,f"pysparkdbt.silver.{table}")
        dlt_obj.alias("trg").merge(df.alias("src"),merge_condistion)\
                            .whenMatchedUpdateAll(condition = f"src.{cdc} >= trg.{cdc}")\
                            .whenNotMatchedInsertAll()\
                            .execute()

        return 1

# COMMAND ----------

# MAGIC %md
# MAGIC #### **CUSTOMERS**

# COMMAND ----------

df_cust = spark.read.table("pysparkdbt.bronze.customers")


# COMMAND ----------

display(df_cust)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Fetch the domain of email id of all customers

# COMMAND ----------

df_cust = df_cust.withColumn("domain",split(col('email'),"@")[1])
display(df_cust)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cleaning phone number column

# COMMAND ----------

df_cust = df_cust.withColumn("phone_number",regexp_replace("phone_number" ,r"[^0-9]", ""))
display(df_cust)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Merging first name and last name

# COMMAND ----------

df_cust = df_cust.withColumn("full_name", concat_ws(" ", df_cust.first_name, df_cust.last_name))

df_cust = df_cust.drop("first_name", "last_name")

display(df_cust)

# COMMAND ----------

cust_obj = transformations()

# COMMAND ----------

cust_df_trns = cust_obj.dedup(df_cust,['customer_id'], 'last_updated_timestamp')
display(cust_df_trns)

# COMMAND ----------

# MAGIC %md
# MAGIC The dataframe didn't had any duplicate values in customer_id column

# COMMAND ----------

df_cust = cust_obj.process_timestamp(cust_df_trns)
display(df_cust)

# COMMAND ----------


if not spark.catalog.tableExists("pysparkdbt.silver.customer"):

    df_cust.write.format("delta")\
        .mode("append")\
        .saveAsTable("pysparkdbt.silver.customer")
else:
    cust_obj.upsert(df_cust,['customer_id'], 'customer', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM pysparkdbt.silver.customer

# COMMAND ----------

# MAGIC %md
# MAGIC #### **DRIVERS**

# COMMAND ----------

df_driver = spark.read.table("pysparkdbt.bronze.drivers")
display(df_driver)

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Cleaning the Phone number similar to the the customer table

# COMMAND ----------

df_driver = df_driver.withColumn("phone_number",regexp_replace("phone_number" ,r"[^0-9]", ""))
display(df_driver)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Dropping first name and last name

# COMMAND ----------

df_driver = df_driver.withColumn("full_name", concat_ws(" ", df_driver.first_name, df_driver.last_name))

df_driver = df_driver.drop("first_name", "last_name")

# COMMAND ----------

display(df_driver)

# COMMAND ----------

driver_obj = transformations()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Applying de-duplication to driver dataframe

# COMMAND ----------

df_driver = driver_obj.dedup(df_driver,['driver_id'], 'last_updated_timestamp')
display(df_driver)


# COMMAND ----------

# Applying process timesstamp function.
df_driver = driver_obj.process_timestamp(df_driver)


# COMMAND ----------

if not spark.catalog.tableExists("pysparkdbt.silver.driver"):

    df_driver.write.format("delta")\
        .mode("append")\
        .saveAsTable("pysparkdbt.silver.driver")
else:
    cust_obj.upsert(df_cust,['driver_id'], 'driver', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %md
# MAGIC #### **Locations**

# COMMAND ----------

df_loc = spark.read.table("pysparkdbt.bronze.locations")
display(df_loc)

# COMMAND ----------

loc_obj = transformations()
df_loc = loc_obj.dedup(df_loc,['location_id'], 'last_updated_timestamp')
df_loc = loc_obj.process_timestamp(df_loc)


# COMMAND ----------

if not spark.catalog.tableExists("pysparkdbt.silver.location"):

    df_loc.write.format("delta")\
        .mode("append")\
        .saveAsTable("pysparkdbt.silver.location")
else:
    loc_obj.upsert(df_loc,['location_id'], 'location', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %md
# MAGIC #### PAYMENTS

# COMMAND ----------

df_pay = spark.read.table("pysparkdbt.bronze.payments")
display(df_pay)

# COMMAND ----------

# MAGIC %md
# MAGIC Add a new column called 'online payment' for card payments.

# COMMAND ----------

df_pay = df_pay.withColumn ("online_payment_status",
            when ( ((col('payment_method')== 'Card') & (col('payment_status')== 'Success')), "online-success" )
            .when( ((col('payment_method')== 'Card') & (col('payment_status') =='Failed')),"online-failed")
            .when ( ((col('payment_method')== 'Card') & (col ('payment_status')=='Pending')), "online-pending")
            .otherwise("offline")
)

# COMMAND ----------

display(df_pay)

# COMMAND ----------

payment_obj = transformations()
df_pay = payment_obj.dedup(df_pay,['payment_id'], 'last_updated_timestamp')
df_pay = payment_obj.process_timestamp(df_pay)


# COMMAND ----------

if not spark.catalog.tableExists("pysparkdbt.silver.payment"):

    df_pay.write.format("delta")\
        .mode("append")\
        .saveAsTable("pysparkdbt.silver.payment")

else:
    payment_obj.upsert(df_pay,['payment_id'], 'payment', 'last_updated_timestamp')
        

# COMMAND ----------

# MAGIC %md
# MAGIC #### VEHICLES

# COMMAND ----------

df_veh = spark.read.table("pysparkdbt.bronze.vehicles")
display(df_veh)
veh_obj = transformations()

# COMMAND ----------

# MAGIC %md
# MAGIC Making make column upper case

# COMMAND ----------

df_veh = df_veh.withColumn("make",upper(col("make")))
display(df_veh)

# COMMAND ----------

vehicle_obj = transformations()
df_veh = vehicle_obj.dedup(df_veh,['vehicle_id'], 'last_updated_timestamp')
df_veh = vehicle_obj.process_timestamp(df_veh)


if not spark.catalog.tableExists("pysparkdbt.silver.vehicle"):

    df_veh.write.format("delta")\
        .mode("append")\
        .saveAsTable("pysparkdbt.silver.vehicle")
else:
    vehicle_obj.upsert(df_veh,['vehicle_id'], 'vehicle', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pysparkdbt.silver.vehicle