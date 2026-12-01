#Display employee id, name and department along with computer id and make of computers allocated to them.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession

my_conf = SparkConf()
my_conf.set("spark.app.name", "my first application")
my_conf.set("spark.master", "local[*]")

spark = SparkSession.builder.config(conf=my_conf).getOrCreate()

try:
    resources_path = Path(__file__).resolve().parents[2] / "resources"
    employee_path = resources_path / "employee.csv"
    computer_path = resources_path / "computer.csv"

    employee_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(employee_path))
        .load()
    )
    computer_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("path", str(computer_path))
        .load()
    )

    joined_df = employee_df.join(computer_df, on="compid", how="inner")
    joined_df.select("id", "ename", "dept", "compid", "make").show()
finally:
    spark.stop()