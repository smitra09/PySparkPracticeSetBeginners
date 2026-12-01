#For a discount of 25.5% being offered on all FMCG item's unit price, display item code, existing unit price as "Old Price" and discounted price as "New Price ".
# Round off the discounted price to two decimal values.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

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
    item_df.filter(col("itemtype")=="FMCG").select(col("itemcode"),col("price").alias("old_price"))\
        .withColumn("new_price",round(col("old_price")-(0.225)*col("old_price"),2)).show()
finally:
    spark.stop()
