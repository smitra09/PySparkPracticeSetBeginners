#Retrieve the designation and salary of employees without any duplication of data.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"

    empdetails_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "empdetails.csv"))
        .load()
    )

    empdetails_df.show()
    empdetails_df.select("designation","salary").distinct().show()
finally:
    spark.stop()
