#Display retailoutlet location and customer type wise total quantity of items sold where customer's gender is Male and item type is Apparels or Computer.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    customer_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "customer.csv"))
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

    purchasebill_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "purchasebill.csv"))
        .load()
    )

    item_df= item_df.filter((col("itemtype")).isin("Apparels","Computer"))
    #item_df.show()
    customer_df=customer_df.filter(col("gender")=="M")
    #customer_df.show()
    joined_df = item_df.join(purchasebill_df,on="itemcode",how="inner")\
        .join(retailoutlet_df,on="roid",how="inner")\
        .join(customer_df,on="custid",how="inner")\

    joined_df.groupBy("location","custtype").agg(sum(col("quantity")).alias("total_quantity")).show()
finally:
    spark.stop()
