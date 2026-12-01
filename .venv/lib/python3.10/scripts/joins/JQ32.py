#For each item, identify the stock availability in the retail outlet R1001. Display itemcode, desc and qtyavailable for the same. If there is no stock available for an item, display 'N.A.' for its quantity on available.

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

    purchasebill_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "purchasebill.csv"))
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

    retailstock_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "retailstock.csv"))
        .load()
    )

    retailstock_df = retailstock_df.filter(col("roid")=="R1001")

    joined_df = item_df.join(retailstock_df,on="itemcode",how="left")
    joined_df\
        .select("itemcode","descr","qtyavailable").na.fill("N.A.",subset=["qtyavailable"]).show(truncate=False)

finally:
    spark.stop()
