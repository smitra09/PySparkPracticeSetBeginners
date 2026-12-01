#The salary of managers has been increased by 20%. Retrieve the empid, existing salary as "Current Salary", increased salary as "New Salary" and the difference of existing and increased salary as "Incremented Amount". Round off the increased salary up to two decimal places.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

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

    salary_df=empdetails_df.select(col("empid"),col("salary").alias("current_salary")).filter(col("designation")=="Manager")
    salary_df.withColumn("new_salary",col("current_salary")+0.20*col("current_salary"))\
        .withColumn("incremented_salary",round(col("New_salary")-col("current_salary"),2)).show()
finally:
    spark.stop()
