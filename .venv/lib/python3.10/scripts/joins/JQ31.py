#Display itemcode, descr, billamount and custid for all items of type 'FMCG'. Display billamount and custid as zero if item is not sold.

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

    customer_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "customer.csv"))
        .load()
    )

    item_df = item_df.filter(col("itemtype")=="FMCG")

    joined_df = item_df.join(purchasebill_df,on="itemcode",how="left").join(customer_df,on="custid",how="left")
    joined_df.fillna(value=0,subset=["custid","billamount"]).select("itemcode","descr","billamount","custid").show(truncate=False)


finally:
    spark.stop()
