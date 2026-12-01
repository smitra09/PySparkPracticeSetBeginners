#Query to display product id,descr, category and discount of all Apparel products from product table

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    product_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "product.csv"))
        .load()
    )

    product_df.select("prodid","price","category","discount").where(product_df.category == "Apparel").show()
    product_df.select("prodid","price","category","discount").filter(product_df.category == "Apparel").show()
    #product_df.select("category").distinct().show()
finally:
    spark.stop()
