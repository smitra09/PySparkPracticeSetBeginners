#Retrieve the itemtype, category of item, and average price rounded to two decimal places of FMCG, Computer type items. The average price must be less than 2000.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, round

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "item.csv"

    item_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    #item_df.show()
    itemtype_df=item_df.filter(col("itemtype").isin("FMCG","Computer"))
    itemtype_df.groupBy("itemtype","category").agg(round(avg("price"),2).alias("average_item_price"))\
        .filter(col("average_item_price")<2000).show()
finally:
    spark.stop()
