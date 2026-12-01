#Display the sale id and sale date of sales made by salesmen working from London.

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

    sale_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "sale.csv"))
        .load()
    )

    salesman_df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "NULL")
        .option("path", str(resources_path / "salesman.csv"))
        .load()
    )

    #employee_df.show()
    #computer_df.show()

    salesman_df = salesman_df.filter(col("location")=="London")
    joined_df = sale_df.join(salesman_df,on="sid",how="inner")
    joined_df.select("saleid","sldate").show()
finally:
    spark.stop()
