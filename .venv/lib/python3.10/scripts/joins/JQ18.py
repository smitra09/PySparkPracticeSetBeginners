#Display the saleman id and names of salesmen who have not made any sales.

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

    joined_df = salesman_df.join(sale_df,on="sid",how="left")
    joined_df.filter(col("sldate").isNull()).select("sid","sname").show()
finally:
    spark.stop()
