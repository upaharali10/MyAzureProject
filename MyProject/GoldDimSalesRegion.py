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

spark.conf.set("fs.azure.account.key.adls.dfs.core.windows.net", "cy0EyHW5pcDM8IchndgdgdsfsfssSJMpF640VWkHbyZBWtckuyjthdhgcgsfa445dsdxQ+6jb+AStRcnVAA==")

# COMMAND ----------

# DBTITLE 1,Cell 8
# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`

# COMMAND ----------

# MAGIC %md
# MAGIC # Working on Dim Region

# COMMAND ----------

df = spark.sql(
    """
    select distinct(SalesRegion) as SalesRegion from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`
    """
)
df.display()

# COMMAND ----------

# DBTITLE 1,Untitled
from delta.tables import DeltaTable
path = "abfss://gold@adls.dfs.core.windows.net/dim_region"
if DeltaTable.isDeltaTable(spark, path):

 df_sink = spark.sql(
    """
    select Dim_Region_Key, SalesRegion from delta.`abfss://gold@adls.dfs.core.windows.net/dim_region`
    """
 )
 print("Table exists")
else:
  df_sink = spark.createDataFrame([], schema= "Dim_Region_Key int, SalesRegion string")
df_sink.display()


# COMMAND ----------

# MAGIC %md
# MAGIC #Left join b/w Old and New data

# COMMAND ----------

# DBTITLE 1,Cell 13
df_lft = df.join(df_sink, df.SalesRegion == df_sink.SalesRegion, "left").select(df.SalesRegion, df_sink.Dim_Region_Key)
df_lft.display()

# COMMAND ----------

df_old = df_lft.filter(df_lft.Dim_Region_Key.isNotNull())
df_old.display()
df_new = df_lft.filter(df_lft.Dim_Region_Key.isNull())
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Get max Dim_Customer_Key

# COMMAND ----------

if incremental_flag == '0':
    max_val = 1
else:
    max_val = df_old.agg(max("Dim_Region_Key")).collect()[0][0]
max_val

# COMMAND ----------

# MAGIC %md
# MAGIC # Creating Surroget Keys in new Dataframe

# COMMAND ----------

# DBTITLE 1,Cell 18
df_new = df_new.withColumn("Dim_Region_Key", lit(max_val+ monotonically_increasing_id()))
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



# COMMAND ----------

#ACID Transactions
from delta.tables import DeltaTable
table_name = 'dim_region'
path = "abfss://gold@adls.dfs.core.windows.net/dim_region"
if DeltaTable.isDeltaTable(spark, path):
    deltaTable = DeltaTable.forPath(spark, path)
    deltaTable.alias("t").merge(
        df.alias("s"),
        "t.Dim_Region_Key = s.Dim_Region_Key").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print("Table updated")
else:
    df.write.format("delta").mode("overwrite").option("mergeschema", "true").save(path)
    print ("Table created")

# COMMAND ----------

# DBTITLE 1,Cell 23
# MAGIC %sql
# MAGIC select * from delta.`abfss://gold@adls.dfs.core.windows.net/dim_region`

# COMMAND ----------

