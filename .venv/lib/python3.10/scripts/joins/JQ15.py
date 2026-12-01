#Display name and department of employees along with the model of the computer allocated to them. Employee details must be displayed with 'Not allocated' against the model column if computer is not allocated to the person.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession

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

    joined_df = employee_df.join(computer_df,on="compid",how="left")
    joined_df.select("ename","dept","model").fillna(value="Not allocated").show()
finally:
    spark.stop()
