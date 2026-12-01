#Retrieve the order id, order status and payment mode of all the orders. Display 'Payment yet not done' against payment mode column if the payment has not been done.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "orders.csv"

    orders_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    #orders_df.show()
    orders_df.withColumn("pymtmode",when(col("pymtmode")=="NULL",lit("Payment not done")).otherwise(col("pymtmode")))\
        .select("orderid","status","pymtmode").show()
finally:
    spark.stop()
