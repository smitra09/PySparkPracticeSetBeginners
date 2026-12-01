#Display id, name, computer id and make of the computers allocated to employees provided model is either 'Precision' or 'Edge'.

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

    employee_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "employee.csv"))
        .load()
    )

    computer_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "computer.csv"))
        .load()
    )

    #employee_df.show()
    #computer_df.show()

    computer_df = computer_df.filter(col("model").isin("Precision","Edge"))
    joined_df = employee_df.join(computer_df,on="compid",how="inner")
    joined_df.select("id","ename","compid","make").show()
finally:
    spark.stop()
