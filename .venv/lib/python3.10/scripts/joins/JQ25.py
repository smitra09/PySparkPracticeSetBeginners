#The management wants the item code and description of the items whose item price matches with the quotation price for more than one quotation.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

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


    joined_df = item_df.alias("i")\
        .join(quotation_df.alias("q"),(col("i.itemcode")==col("q.itemcode")),"inner").filter(col("i.price")==col("q.quotedprice"))
    joined_df.groupBy("i.itemcode","i.descr").agg(count(col("*")).alias("count")).filter(col("count")>1).show()
finally:
    spark.stop()
