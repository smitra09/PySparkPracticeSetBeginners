#Display department and number of computers made by Dell allocated in that department.

from pathlib import Path

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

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

    computer_df = computer_df.filter(col("make").isin("Dell"))
    joined_df = employee_df.join(computer_df,on="compid",how="inner")
    joined_df.groupBy("dept").agg(count("compid").alias("no_of_computers")).show()
finally:
    spark.stop()
