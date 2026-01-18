# Databricks notebook source
from pyspark.sql.functions import *


# COMMAND ----------

# MAGIC %md
# MAGIC # create Widget

# COMMAND ----------

dbutils.widgets.text("incremental flag","0")

# COMMAND ----------

# MAGIC %md
# MAGIC #check incremental run

# COMMAND ----------

incremental_flag = dbutils.widgets.get("incremental flag")
incremental_flag

# COMMAND ----------

# MAGIC %md
# MAGIC #connection with adls

# COMMAND ----------

spark.conf.set("fs.azure.account.key.adls.dfs.core.windows.net", "cy0EyHdghdhdyyftytryghfeSJMpF640VWkHbyZBWtcSLMCxumg8fh1lvNrRWYwwEdxQ+6jb+AStRcnVAA==")

# COMMAND ----------

# DBTITLE 1,Cell 8
# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`

# COMMAND ----------

# MAGIC %md
# MAGIC # Working on Dim Product

# COMMAND ----------

df = spark.sql(
    """
    select distinct(ProductId) as ProductId, ProductName, ProductCategory, UnitPrice from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`
    """
)
df.display()

# COMMAND ----------

# DBTITLE 1,Untitled
from delta.tables import DeltaTable

path = "abfss://gold@adls.dfs.core.windows.net/dim_product"
if DeltaTable.isDeltaTable(spark, path):

 df_sink = spark.sql(
    """
    select Dim_Product_Key, ProductId, ProductName,ProductCategory, UnitPrice from delta.`abfss://gold@adls.dfs.core.windows.net/dim_product`
    """
 )
 print("Table exists")
else:
  df_sink = spark.createDataFrame([], schema= "Dim_Product_Key int, ProductId int, ProductName string,ProductCategory string, UnitPrice double")
df_sink.display()


# COMMAND ----------

# MAGIC %md
# MAGIC #Left join b/w Old and New data

# COMMAND ----------

# DBTITLE 1,Cell 13
df_lft = df.join(df_sink, df.ProductId == df_sink.ProductId, "left").select(df.ProductId, df.ProductName, df.ProductCategory, df.UnitPrice, df_sink.Dim_Product_Key)
df_lft.display()

# COMMAND ----------

df_old = df_lft.filter(df_lft.Dim_Product_Key.isNotNull())
df_old.display()
df_new = df_lft.filter(df_lft.Dim_Product_Key.isNull())
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Get max Dim_Product_Key

# COMMAND ----------

if incremental_flag == '0':
    max_val = 1
else:
    max_val = df_old.agg(max("Dim_Product_Key")).collect()[0][0]
max_val

# COMMAND ----------

# MAGIC %md
# MAGIC # Creating Surroget Keys in new Dataframe

# COMMAND ----------

# DBTITLE 1,Cell 18
df_new = df_new.withColumn("Dim_Product_Key", lit(max_val+ monotonically_increasing_id()))
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Union b/w old naw

# COMMAND ----------

df = df_old.union(df_new)
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #SCD 1 or 2
# MAGIC

# COMMAND ----------

# DBTITLE 1,Cell 22
#ACID Transactions
from delta.tables import DeltaTable
table_name = 'dim_product'
path = "abfss://gold@adls.dfs.core.windows.net/dim_product"

# Deduplicate to ensure unique Dim_Product_Key values
df_dedup = df.dropDuplicates(["Dim_Product_Key"])

if DeltaTable.isDeltaTable(spark, path):    
    deltaTable = DeltaTable.forPath(spark, path)
    deltaTable.alias("t").merge(
        df_dedup.alias("s"),
        "t.Dim_Product_Key = s.Dim_Product_Key").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print ("Table updated")
else:
    df_dedup.write.format("delta").mode("overwrite").option("mergeschema", "true").save(path)
    print ("Table created")

# COMMAND ----------

# DBTITLE 1,Cell 23
# MAGIC %sql
# MAGIC select * from delta.`abfss://gold@adls.dfs.core.windows.net/dim_product`

# COMMAND ----------

