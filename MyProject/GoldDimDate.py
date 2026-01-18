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

spark.conf.set("fs.azure.account.key.adls.dfs.core.windows.net", "cy0EyHWfhfyfytdeydyJMpF640VWkHbyZBWtcSLMCxumg8fh1lvNrRWYwwEdxQ+6jb+AStRcnVAA==")

# COMMAND ----------

# DBTITLE 1,Cell 8
# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`

# COMMAND ----------

# MAGIC %md
# MAGIC # Working on Dim Date

# COMMAND ----------

# DBTITLE 1,Cell 10
df = spark.sql(
    """
    select distinct(OrderDate) as OrderDate from parquet.`abfss://silver@adls.dfs.core.windows.net/silverdata`
    """
)
df = df.withColumn('Year', year(df.OrderDate))
df = df.withColumn('Month', month(df.OrderDate))
df = df.withColumn('Day', dayofmonth(df.OrderDate))
display(df)

# COMMAND ----------

# DBTITLE 1,Untitled
from delta.tables import DeltaTable
path = "abfss://gold@adls.dfs.core.windows.net/dim_date"
if DeltaTable.isDeltaTable(spark, path):

 df_sink = spark.sql(
    """
    select Dim_Date_Key, OrderDate, Year, Month, Day from delta.`abfss://gold@adls.dfs.core.windows.net/dim_date`
    """
 )
 print("Table exists")
else:
  df_sink = spark.createDataFrame([], schema= "Dim_Date_Key int, OrderDate Date, Year int, Month int, Day int")
df_sink.display()


# COMMAND ----------

# MAGIC %md
# MAGIC #Left join b/w Old and New data

# COMMAND ----------

# DBTITLE 1,Cell 13
df_lft = df.join(df_sink, df.OrderDate == df_sink.OrderDate, "left").select(df.OrderDate, df.Year, df.Month, df.Day,df_sink.Dim_Date_Key)
df_lft.display()

# COMMAND ----------

df_old = df_lft.filter(df_lft.Dim_Date_Key.isNotNull())
df_old.display()
df_new = df_lft.filter(df_lft.Dim_Date_Key.isNull())
df_new.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Get max Dim_Customer_Key

# COMMAND ----------

if incremental_flag == '0':
    max_val = 1
else:
    max_val = df_old.agg(max("Dim_Date_Key")).collect()[0][0]
max_val

# COMMAND ----------

# MAGIC %md
# MAGIC # Creating Surroget Keys in new Dataframe

# COMMAND ----------

# DBTITLE 1,Cell 18
df_new = df_new.withColumn("Dim_Date_Key", lit(max_val+ monotonically_increasing_id()))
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
table_name = 'dim_date'
path = "abfss://gold@adls.dfs.core.windows.net/dim_date"
if DeltaTable.isDeltaTable(spark, path):
    deltaTable = DeltaTable.forPath(spark, path)
    deltaTable.alias("t").merge(
        df.alias("s"),
        "t.Dim_Date_Key = s.Dim_Date_Key").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print ("Table updated")
else:
    df.write.format("delta").mode("overwrite").option("mergeschema", "true").save(path)
    print ("Table created")

# COMMAND ----------

# DBTITLE 1,Cell 23
# MAGIC %sql
# MAGIC select * from delta.`abfss://gold@adls.dfs.core.windows.net/dim_date`

# COMMAND ----------

