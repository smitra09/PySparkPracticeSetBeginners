#Retrieve the employee id, employee name of billing staff and the retail outlet where they work. Perform a case insensitive search.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    data_path = Path(__file__).resolve().parents[2] / "resources" / "empdetails.csv"

    empdetails_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(data_path))
        .load()
    )

    empdetails_df.select("empid","empname","worksin").filter(lower(col("designation"))=="billing staff").show()


finally:
    spark.stop()
