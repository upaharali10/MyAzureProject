# Databricks notebook source
from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC # Establish Connection

# COMMAND ----------

# DBTITLE 1,Untitled
spark.conf.set("fs.azure.account.key.adls.dfs.core.windows.net", "cy0Eyvfhhdgdgxa47fhfhk75ghdgs8640VWkHbyZBWtcSLMCxumg8fh1lvNrRWYwwEdxQ+6jb+AStRcnVAA==")

# COMMAND ----------

display(dbutils.fs.ls("abfss://bronze@adls.dfs.core.windows.net/raw_data"))

# COMMAND ----------

filename = dbutils.fs.ls("abfss://bronze@adls.dfs.core.windows.net/raw_data")[0].name
filename

# COMMAND ----------

# DBTITLE 1,Cell 6
df = spark.read.format("parquet").option("inferSchema", "true").load(f"abfss://bronze@adls.dfs.core.windows.net/raw_data/{filename}")

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC #Convert to title case

# COMMAND ----------

# DBTITLE 1,Cell 9
df = df.withColumn("Country",initcap(col("Country")))
df = df.withColumn("SalesRegion",initcap(col("SalesRegion")))
df = df.withColumn("ProductName",initcap(col("ProductName")))
df = df.withColumn("CustomerName",initcap(col("CustomerName")))

# COMMAND ----------

# MAGIC %md
# MAGIC # remove all rows of the all value missing

# COMMAND ----------

df = df.dropna(how="all")
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Remove duplicates

# COMMAND ----------

df = df.dropDuplicates()
df.display()

# COMMAND ----------

df.write.format("parquet").mode("overwrite").save("abfss://silver@adls.dfs.core.windows.net/silverdata")

# COMMAND ----------

display(dbutils.fs.ls("abfss://silver@adls.dfs.core.windows.net/silverdata"))

# COMMAND ----------

