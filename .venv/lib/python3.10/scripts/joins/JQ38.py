#For items of type Apparels, identify quantity available at each retail outlet location. Display itemcode, item description, quantity available and retail outlet location.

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

    salesman_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "salesman.csv"))
        .load()
    )

    item_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "item.csv"))
        .load()
    )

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

    item_df = item_df.filter(col("itemtype")=="Apparels")
    joined_df = item_df.join(retailstock_df,on="itemcode",how="inner").join(retailoutlet_df,on="roid",how="inner")
    joined_df.select("itemcode","descr","location","qtyavailable").show()

finally:
    spark.stop()
