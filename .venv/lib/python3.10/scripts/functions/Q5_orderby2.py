#Display product id, category and discount of the products which belongs to the category ‘Sports’ or ‘Apparel’ in ascending order of category and discount.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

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

    product_df.select("prodid","category","discount").filter(col("category").isin("Sports","Apparel"))\
        .orderBy(col("category").asc(), col("discount").asc()).show()
finally:
    spark.stop()
