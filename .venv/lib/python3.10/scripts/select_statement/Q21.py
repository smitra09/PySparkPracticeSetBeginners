#Retrieve quotationid, qdate and quotedprice for quotations that are quoted in 1400 to 2150 range (not inclusive of these values).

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

    quotation_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "quotation.csv"))
        .load()
    )

    quotation_df.select("quotationid","qdate","quotedprice").filter((col("quotedprice")> 1400) & (col("quotedprice")< 2150)).show()
finally:
    spark.stop()
