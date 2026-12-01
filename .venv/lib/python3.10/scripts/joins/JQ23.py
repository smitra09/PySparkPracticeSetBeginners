#The management of EasyShop would like to know the retail outlet ids and the details like description, type and retail unit price of items whose retail unit price is more than 1500.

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

    item_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "item.csv"))
        .load()
    )

    retailstock_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailstock.csv"))
        .load()
    )

    retailstock_df = retailstock_df.filter(col("unitprice")>1500)
    joined_df = item_df.join(retailstock_df,on="itemcode",how="inner")
    joined_df.select("roid","descr","itemtype","unitprice").show()
finally:
    spark.stop()
