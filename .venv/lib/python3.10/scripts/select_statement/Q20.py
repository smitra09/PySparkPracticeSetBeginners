#The management want to increase salary of all employees by 10%. Write a query to display empid, current salary, increased salary and increment amount.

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

    #empdetails_df.show()
    salary_df = empdetails_df.select("empid","salary").withColumn("New Salary",col("salary")+col("salary")*0.10)\
        .withColumn("Incremented Salary",col("salary")*0.10).show()


finally:
    spark.stop()
