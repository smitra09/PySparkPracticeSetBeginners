#Retrieve the total number of orders made and the number of orders for which payment has been done.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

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

    orders_df.show()
    orders_df = orders_df.withColumn("amountpaid",when(col("amountpaid")=="NULL",None).otherwise(col("amountpaid")))
    orders_df.groupBy().agg(count("orderid").alias("total_orders_count"),count("amountpaid").alias("paid_orders_count")).show()
finally:
    spark.stop()
