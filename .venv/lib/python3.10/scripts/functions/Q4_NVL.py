#Write a query to display the product description and discount for all the products. Display the value 'No Description' if description is not having any value i.e. NULL.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "product.csv"

    product_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    remove_null_df = product_df.withColumn("pdesc_null",when(col("pdesc")=="NULL",lit("No Description")).otherwise(col("pdesc"))).show()
    #remove_null_df.na.fill("No Description",subset=["pdesc_null"]).show()
finally:
    spark.stop()
