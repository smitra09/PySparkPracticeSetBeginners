#The Manager of EasyShop would like to know details of those items for which quotations have been accepted. Display itemcode, item description, category and quotedprice for the same.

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

    quotation_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "quotation.csv"))
        .load()
    )

    quotation_df = quotation_df.filter(col("qstatus")=="Accepted")
    joined_df = item_df.join(quotation_df,on="itemcode",how="inner")
    joined_df.select("itemcode","descr","category","quotedprice").show()
finally:
    spark.stop()
