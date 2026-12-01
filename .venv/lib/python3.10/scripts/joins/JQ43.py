#Identify the quotations submitted by the supplier for each item of type 'Computer' or 'FMCG'. Display itemtype, description and quotationid for the same. If the quotation has not been received for an item, display 'No quotation received' for quotationid.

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

    quotation_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "quotation.csv"))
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

    item_df = item_df.filter(col("itemtype").isin("Computer","FMCG"))

    joined_df = item_df.join(quotation_df,on="itemcode",how="left")
    joined_df.fillna(value="No quotation received",subset=["quotationid"]).select("itemtype","descr","quotationid").show(truncate=False)
finally:
    spark.stop()
