#Retrieve the designation and salary of all 'Manager' and 'Billing Staff' who have salary in the range of 2500 to 5000 (both inclusive).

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

    empdetails_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "empdetails.csv"))
        .load()
    )

    empdetails_df.select("designation","salary")\
        .filter((col("designation").isin("Manager","Billing Staff"))&(col("salary").between(2500,5000))).show()
finally:
    spark.stop()
