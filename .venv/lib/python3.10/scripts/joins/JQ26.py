# Assignment 77: Mandatory

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, datediff, to_date

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    orders_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "orders.csv"))
        .load()
    )

    quotation_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "quotation.csv"))
        .load()
    )

    orders_df= orders_df.withColumn("delivereddate",date_format(to_date(col("delivereddate"),"dd/MM/yyyy"),"yyyy-MM-dd"))\
        .withColumn("orderdate",date_format(to_date(col("orderdate"),"dd/MM/yyyy"),"yyyy-MM-dd"))
    orders_df = orders_df.withColumn("date_difference",datediff(col("delivereddate"),col("orderdate"))).filter(col("date_difference")<=5)
    joined_df = quotation_df.join(orders_df,on="quotationid",how="inner")
    joined_df.select("sname","quotationid").show()
finally:
    spark.stop()
