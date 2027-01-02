# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6c2d1d5a-dec2-4fc7-97ee-b2bfbfec4e96",
# META       "default_lakehouse_name": "RetailSales",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "6c2d1d5a-dec2-4fc7-97ee-b2bfbfec4e96",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Calculate Sales
# Writes net sales and the sales target to the RetailSales lakehouse.

# PARAMETERS CELL ********************

# Refresh sales passes the target from Sales Settings
sales_target = 1000

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from decimal import Decimal
from pyspark.sql import functions as F

rows = [
    # Region, product, gross sale, refund
    ("North", "Bikes", "1200.00", "0.00"),
    ("North", "Helmets", "150.00", "150.00"),
    ("South", "Bikes", "980.00", "0.00"),
    ("South", "Gloves", "75.50", "0.00"),
    ("East", "Bikes", "1430.00", "0.00"),
    ("East", "Helmets", "210.00", "0.00"),
    ("West", "Gloves", "99.90", "0.00"),
    ("West", "Bikes", "1105.00", "0.00"),
]

def net_sales(gross, refund):
    return gross - refund

sales = spark.createDataFrame(
    [(region, product, Decimal(gross), Decimal(refund), net_sales(Decimal(gross), Decimal(refund)))
     for region, product, gross, refund in rows],
    "region string, product string, gross_amount decimal(18,2), returns decimal(18,2), amount decimal(18,2)",
).withColumn("sales_target", F.lit(int(sales_target)))
table = "RetailSales.dbo.sales"
sales.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(table)
display(spark.table(table).groupBy("region").agg(
    F.sum("gross_amount").alias("gross_sales"),
    F.sum("returns").alias("returns"),
    F.round(F.sum("amount"), 2).alias("net_sales"),
    F.max("sales_target").alias("target"),
).orderBy("region"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
