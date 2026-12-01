#Retrieve the itemcode and average of quantity available in retail outlets where the average of quantity available is less than 75.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "retailstock.csv"

    retailstock_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    retailstock_df.groupBy("itemcode").agg(avg("qtyavailable").alias("average_quantity")).filter(col("average_quantity")<75).show()
finally:
    spark.stop()
