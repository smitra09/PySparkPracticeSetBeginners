#A discount of 22.5% being offered on all sports category item's unit price, Write a query to display product id, product description, existing unit price as "Old_Price" 
# and discounted price as "New_Price" for sports category item. Round off the discounted price to two decimal places.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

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

    product_df.filter(col("category") == "Sports").select(col("prodid"),col("pdesc"),col("price").alias("old_price"))\
        .withColumn("new_price",round(col("old_price")-0.225*col("old_price"),2)).show()
finally:
    spark.stop()
