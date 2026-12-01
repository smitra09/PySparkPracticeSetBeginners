#The management of EasyShop would like to know the description, type of items and amount billed to customers for retail outlet 'R1001'.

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

    purchasebill_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "purchasebill.csv"))
        .load()
    )

    purchasebill_df = purchasebill_df.filter(col("roid")=="R1001")
    joined_df = item_df.join(purchasebill_df,on="itemcode",how="inner")
    joined_df.select("descr","itemtype","billamount").show(truncate=False)

finally:
    spark.stop()
