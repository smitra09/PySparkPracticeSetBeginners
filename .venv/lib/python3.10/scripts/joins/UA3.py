#Write a query prodid,pdesc, category, discount of products that have less than 10% discount or whose category is 'Sports'. Do not display duplicate records.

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

    df1 = product_df.select("prodid","pdesc","category","discount").filter(col("discount")<10)
    df2 = product_df.select("prodid","pdesc","category","discount").filter(col("category")=="Sports")

    df1.union(df2).distinct().show()
finally:
    spark.stop()
