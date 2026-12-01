#Write a query to display Product Id, Product Description and Category of those products whose category name is electronics. Do case insensitive comparison.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower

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

    #product_df.printSchema()
    #product_df.select("prodid","pdesc","category").filter(col("category").lower().isin(col("electronics"))).show()
    result_df = product_df.select("prodid", "pdesc", "category").where(lower(col("category")) == "electronics")
    result_df.show()
finally:
    spark.stop()
