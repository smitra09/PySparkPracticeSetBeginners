#Retrieve the maximum salary, minimum salary, total salary and average salary of employees.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, max, min, sum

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

    empdetails_df.groupBy().agg(max("salary").alias("max_salary"),min("salary").alias("min_salary"),sum("salary").alias("total_salary"),avg("salary").alias("avg_salary")).show()
finally:
    spark.stop()
