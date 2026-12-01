#Retrieve the retailoutlet and the number of items stocked for that outlet.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import count

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    retailoutlet_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailoutlet.csv"))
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

    joined_df = retailstock_df.join(retailoutlet_df,on="roid",how="inner")
    joined_df.groupBy("roid").agg(count("itemcode").alias("no_of_items")).show()

finally:
    spark.stop()
