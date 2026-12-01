#Retrieve the supplier name for those quotations whose average quoted price for all quotations quoted by them is more than 500 and the quotation status is closed. Also, display average quoted price.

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

    quotation_df.filter(col("qstatus")=="Closed").groupBy("sname").agg(avg("quotedprice").alias("avg_qprice"))\
        .filter(col("avg_qprice")>500).show()
finally:
    spark.stop()
