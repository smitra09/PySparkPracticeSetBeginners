#Retrive the name of the supplier who has quoted greater than 1000 and the quotation status is closed and average of quoted price is less than 4500. Also display the average quoted price.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "quotation.csv"

    quotation_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    quotation_df = quotation_df.filter((col("qstatus")=="Closed") & (col("quotedprice")>1000))
    quotation_df.groupBy("sname").agg(avg(col("quotedprice")).alias("avg_quotedprice")).filter(col("avg_quotedprice")<4500).show()
finally:
    spark.stop()
