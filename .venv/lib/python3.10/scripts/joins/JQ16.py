#Display id, name, department of employees along with model of computer allocated to them. The details for employee or computer should be displayed even if the employee has not been allocated a computer or a computer is not assigned to an employee.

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

    joined_df = employee_df.join(computer_df,on="compid",how="full")
    joined_df.select("id","ename","dept","model").show()
finally:
    spark.stop()
