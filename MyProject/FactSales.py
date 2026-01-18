# Databricks notebook source
from pyspark.sql.functions import *


# COMMAND ----------

# MAGIC %md
# MAGIC #Connection with ADLS

# COMMAND ----------

spark.conf.set("fs.azure.account.key.adls.dfs.core.windows.net", "cy0EyHW5FH8bK33vWWSJMpF640VWk223vcccHbyZBWtcSLMCxumg8fh1lvNrRWYwwEdxQ+6jb+AStRcnVAA==")

# COMMAND ----------

# MAGIC %md
# MAGIC #Load All Dimentions

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customer Dimention

# COMMAND ----------

df_customer = spark.sql(
    """
    select *  from delta.`abfss://gold@adls.dfs.core.windows.net/dim_customer`
    """
)
df_customer.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Product Dimention

# COMMAND ----------

df_product = spark.sql(
    """
    select *  from delta.`abfss://gold@adls
    .dfs.core.windows.net/dim_product`
    """
)
df_product.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimention Date

# COMMAND ----------

df_date = spark.sql(
    """
    select *  from delta.`abfss://gold@adls.dfs.core.windows.net/dim_date`
    """
)
df_date.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimention SalesRegion

# COMMAND ----------

df_region = spark.sql(
    """
    select *  from delta.`abfss://gold@adls.dfs.core.windows.net/dim_region`
    """
)
df_region.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Load Silver Data

# COMMAND ----------

# DBTITLE 1,Untitled
df_silver = spark.sql(
    """
    select * from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`
    """
)
df_silver.display()


# COMMAND ----------

# MAGIC %md
# MAGIC #Create Fact Table

# COMMAND ----------

# DBTITLE 1,Cell 16
df_fact = df_silver.join(df_customer, df_silver.CustomerID == df_customer.CustomerId, "left").join(df_product, df_silver.ProductID == df_product.ProductId, "left").join(df_date, df_silver.OrderDate == df_date.OrderDate, "left").join(df_region, df_silver.SalesRegion == df_region.SalesRegion, "left").select(df_customer.Dim_Customer_Key, df_product.Dim_Product_Key, df_date.Dim_Date_Key, df_region.Dim_Region_Key,df_silver.UnitPrice,df_silver.TotalPrice,df_silver.Quantity)

# COMMAND ----------

df_fact.display()

# COMMAND ----------

# MAGIC %md 
# MAGIC # SCD 1 or 2

# COMMAND ----------

# DBTITLE 1,Untitled
#ACID Transactions
from delta.tables import DeltaTable
table_name = 'dim_factsales'
path = "abfss://gold@adls.dfs.core.windows.net/dim_factsales"
if DeltaTable.isDeltaTable(spark, path):
    deltaTable = DeltaTable.forPath(spark, path)
    deltaTable.alias("t").merge(
        df_fact.alias("s"),
        "t.Dim_Region_Key = s.Dim_Region_Key and t.Dim_Date_Key = s.Dim_Date_Key and t.Dim_Product_Key = s.Dim_Product_Key and t.Dim_Customer_Key = s.Dim_Customer_Key").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print("Table updated")
else:
    df_fact.write.format("delta").mode("overwrite").option("mergeschema", "true").save(path)
    print ("Table created")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from delta.`abfss://gold@adls.dfs.core.windows.net/dim_factsales`

# COMMAND ----------

