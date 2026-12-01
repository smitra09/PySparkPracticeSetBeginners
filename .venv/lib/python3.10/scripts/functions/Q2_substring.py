# Write a query to display the product id, first five characters of product description and category.
from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, substring

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    product_path = Path(__file__).resolve().parents[2] / "resources" / "product.csv"
    product_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(product_path))
        .load()
    )

    product_df.printSchema()
    product_df.select(
        "prodid",
        substring(col("pdesc"), 1, 5).alias("pdesc"),
        "category",
    ).show()
finally:
    spark.stop()
