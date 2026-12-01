#Display the product id, category and price of those products whose price is same.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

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

    joined_df = product_df.alias("p1").join(product_df.alias("p2"),(col("p1.price")==col("p2.price")) &(col("p1.prodid")!=col("p2.prodid")),"inner")
    joined_df.select("p1.prodid","p1.category","p1.price").show()
finally:
    spark.stop()
