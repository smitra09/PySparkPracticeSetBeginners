#Write a query to display product id, description, category and discount of all Apparel products that have discount more than 5 percent.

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

    product_df.show()
    product_df.select("prodid","price","category","discount").filter((product_df.category == "Apparel") & (product_df.discount > 5)).show()
    product_df.select("prodid","price","category","discount").filter(product_df.category == "Apparel").filter(product_df.discount > 5).show()
finally:
    spark.stop()
